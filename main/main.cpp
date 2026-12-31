/*
 * A1 无线桥接正式固件 - ESP32-S3 USB Host + Wi-Fi TCP 透传
 *
 * 链路：
 *   A1 --(原厂 7pin 线)--> CP2102 小板 --(USB)--> ESP32-S3 USB 口 (OTG Host)
 *   ESP32 --(Wi-Fi TCP 8888)--> WSL a1_tcp_pty_bridge.py --> /tmp/ttyA1 --> rplidar_ros
 *
 * 设计要点：
 *   1) Wi-Fi STA + DHCP，不再写死 192.168.2.100；mDNS 广播 a1-bridge.local:8888。
 *   2) Wi-Fi 断线后退避重连；TCP 断线回 accept；CP2102 拔插后自动重新枚举。
 *   3) USB 回调收到 A1 字节立刻 send 到 TCP，不攒包、不解析、不改写。
 *   4) 电机由 DTR 控制：**默认不转**。开机 / TCP 客户端连入都不自动启动电机，
 *      只有收到控制端口（8889）的 "MOTOR ON" 才转（对应网页上点击“开始测量”）；
 *      "MOTOR OFF"、TCP 客户端断开、Wi-Fi 断线都会让电机停转。
 *      注意：DTR 过不了 Wi-Fi，只能在固件端处理。
 *   5) 数据端口（8888）保持完全透明：TCP 收到字节原样写回 CP210x，不解析 RPLIDAR 协议。
 *   6) 控制端口（8889）为简单 ASCII 行协议：MOTOR ON / MOTOR OFF / STATUS / PING。
 *
 * 基于乐鑫官方 cdc_acm_vcp 示例（CC0-1.0）。
 */
#include <stdio.h>
#include <string.h>
#include <strings.h>
#include <errno.h>
#include <assert.h>
#include <memory>
#include <algorithm>

#include "sdkconfig.h"
#include "esp_log.h"
#include "esp_timer.h"
#include "esp_random.h"
#include "esp_system.h"
#include "esp_event.h"
#include "esp_netif.h"
#include "esp_wifi.h"
#include "nvs_flash.h"
#include "mdns.h"
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/semphr.h"
#include "freertos/event_groups.h"
#include "freertos/stream_buffer.h"
#include "freertos/queue.h"
#include "lwip/sockets.h"
#include "lwip/netdb.h"
#include "usb/cdc_acm_host.h"
#include "usb/vcp_cp210x.hpp"
#include "usb/vcp.hpp"
#include "usb/usb_host.h"

using namespace esp_usb;

static const char *TAG = "A1_BRIDGE";

// ======================= 配置区（idf.py menuconfig） =======================
#ifndef CONFIG_A1_WIFI_SSID
#define CONFIG_A1_WIFI_SSID "YOUR_WIFI_SSID"
#endif
#ifndef CONFIG_A1_WIFI_PASSWORD
#define CONFIG_A1_WIFI_PASSWORD "YOUR_WIFI_PASSWORD"
#endif
#ifndef CONFIG_A1_MDNS_HOSTNAME
#define CONFIG_A1_MDNS_HOSTNAME "a1-bridge"
#endif
#ifndef CONFIG_A1_TCP_PORT
#define CONFIG_A1_TCP_PORT 8888
#endif
#ifndef CONFIG_A1_CTRL_PORT
#define CONFIG_A1_CTRL_PORT 8889
#endif
#ifndef CONFIG_A1_TS_PORT
#define CONFIG_A1_TS_PORT 8891
#endif

static const uint16_t TCP_PORT = (uint16_t)CONFIG_A1_TCP_PORT;
static const uint16_t CTRL_PORT = (uint16_t)CONFIG_A1_CTRL_PORT;
static const uint16_t TS_PORT = (uint16_t)CONFIG_A1_TS_PORT;
// ========================================================================

#define WIFI_CONNECTED_BIT BIT0
#define WIFI_RETRY_BIT     BIT1

static EventGroupHandle_t g_wifi_evt;
static volatile bool g_wifi_connected = false;
static volatile uint32_t g_wifi_retry_count = 0;
static char g_ip_str[16] = "0.0.0.0";
static bool g_mdns_started = false;

// 全局状态，由 g_lock 保护
static SemaphoreHandle_t g_lock;
static CdcAcmDevice *g_vcp = nullptr;
static int g_client_fd = -1;
static SemaphoreHandle_t g_dev_disconnected_sem;
static SemaphoreHandle_t g_data_lock;    // 保护数据 socket 的 send/close
static StreamBufferHandle_t g_usb_tx_sb; // USB RX -> TCP TX 环形缓冲（解耦 USB 回调与 Wi-Fi 发送）
static volatile int g_rx_stream_drops = 0; // 环形缓冲满时丢弃的字节数
static volatile size_t g_rx_bytes = 0;   // A1 -> TCP 累计字节
static volatile size_t g_tx_bytes = 0;   // TCP -> A1 累计字节
static volatile bool g_motor_on = false; // 电机当前状态（由 set_motor_locked 维护）
static volatile uint32_t g_rx_dropped_packets = 0; // g_lock 被占用时丢弃的 USB IN 包数

// ---------- 电机 DTR：调用前必须持有 g_lock ----------
static void set_motor_locked(bool on)
{
    if (!g_vcp) {
        g_motor_on = false;
        return;
    }
    // rplidar 约定：DTR=false 电机转，DTR=true 电机停
    esp_err_t err = g_vcp->set_control_line_state(!on, false);
    if (err != ESP_OK) {
        ESP_LOGE(TAG, "set_control_line_state(%s) failed: %s",
                 on ? "ON" : "OFF", esp_err_to_name(err));
    } else {
        g_motor_on = on;
        ESP_LOGI(TAG, "[MOTOR] %s (DTR=%d)", on ? "ON" : "OFF", on ? 0 : 1);
    }
}

static void shutdown_client_locked(void)
{
    if (g_client_fd >= 0) {
        if (g_data_lock) {
            xSemaphoreTake(g_data_lock, portMAX_DELAY);
        }
        shutdown(g_client_fd, SHUT_RDWR);
        if (g_data_lock) {
            xSemaphoreGive(g_data_lock);
        }
    }
}

// ---------- 每帧（每个扫描周期）采集时间戳 ----------
// A1 legacy 扫描节点为 5 字节（与 SDK sl_lidar_response_measurement_node_t 一致：
// byte0 sync_quality：bit0=S(帧起始)/bit1=其反码/bit2..7=质量；byte1 = angle_q6_checkbit
// 低字节：bit0=checkbit 必须为 1；byte2 = angle 高字节；byte3/4 = distance_q2）。
// 这里用与 RPLIDAR SDK (handler_normalnode.cpp) 完全相同的状态机在转发流上找“帧起始节点”，
// 在 USB 收到该节点最后一个字节的瞬间用 esp_timer_get_time() 打采集时间戳（µs，单调时钟），
// 通过独立 TCP 端口 8891 以 ASCII 行 "T <seq> <esp_us>\n" 发给 PC。
// 数据端口 8888 仍然完全透明不解析。
typedef struct {
    uint32_t seq;
    int64_t us;
} scan_ts_event_t;

static QueueHandle_t g_ts_queue = nullptr;      // 最多 16 个未发事件
static volatile uint32_t g_scan_events = 0;    // 累计检测到的帧起始数
static volatile uint32_t g_ts_sent = 0;        // 累计已发送事件
static volatile uint32_t g_ts_dropped = 0;     // 队列满丢弃数
static volatile uint32_t g_rx_raw_bytes = 0;      // USB 原始收字节（区分 A1 没发 vs 没解析）
static volatile uint32_t g_nodes = 0;             // 已解析节点数
static volatile int64_t g_last_rx_us = 0;         // 上次 USB 收数据时刻
static volatile int g_scan_cmd_err = 0;           // 上次 A5 20/25 tx 返回码
static volatile uint32_t g_scan_sent = 0;         // 已发给手机的 scan 帧数
static volatile int g_phone_send_err = 0;         // 发手机失败次数
static uint8_t g_node_buf[5];
static int g_node_pos = 0;

static void relay_node(const uint8_t *b);
static void a1_scan_parser_reset(void)
{
    g_node_pos = 0;
}

static inline void a1_scan_parser_feed(const uint8_t *data, size_t len)
{
    for (size_t i = 0; i < len; ++i) {
        uint8_t b = data[i];
        switch (g_node_pos) {
        case 0:
            if (((b >> 1) ^ b) & 0x01) {
                g_node_buf[0] = b;
                g_node_pos = 1;
            }
            break;
        case 1:
            if (b & 0x01) {
                g_node_buf[1] = b;
                g_node_pos = 2;
            } else {
                g_node_pos = 0;
            }
            break;
        case 2:
        case 3:
            g_node_buf[g_node_pos++] = b;
            break;
        default:   /* pos == 4: 第 5 个字节，节点结束 */
            g_node_buf[4] = b;
            g_node_pos = 0;
            relay_node(g_node_buf);
            if (g_node_buf[0] & 0x01) {   // S bit：新的一帧开始
                scan_ts_event_t ev;
                ev.us = esp_timer_get_time();
                ev.seq = g_scan_events + 1;
                g_scan_events = ev.seq;
                if (g_ts_queue && xQueueSend(g_ts_queue, &ev, 0) != pdTRUE) {
                    g_ts_dropped = g_ts_dropped + 1;
                }
            }
            break;
        }
    }
}

// ---------- USB -> TCP：读到即入环形缓冲，USB 回调绝不阻塞 ----------
// 旧实现直接在 USB 事件回调里持 g_lock 调阻塞 send()：Wi-Fi 发送缓冲一满，send 阻塞就会
// 卡死 USB 事件任务，A1 数据在 CP2102 侧溢出 → PC 端出现 0.4~1.6s 的 TCP 断流（实测）。
// 现在回调只做无阻塞入队（24KB 约可吸收 2s 抖动）；独立 tcp_tx_task 负责阻塞发送/重试。
static bool handle_rx(const uint8_t *data, size_t data_len, void *arg)
{
    (void)arg;
    g_rx_raw_bytes += (uint32_t)data_len;
    g_last_rx_us = esp_timer_get_time();
    a1_scan_parser_feed(data, data_len);
    if (g_client_fd < 0) {
        return true;
    }
    size_t queued = xStreamBufferSend(g_usb_tx_sb, data, data_len, 0);
    if (queued < data_len) {
        g_rx_stream_drops += (int)(data_len - queued);
    }
    return true;
}

// 独立发送任务：从环形缓冲取数据并写到 TCP 客户端（阻塞发送只发生在这里）
static void tcp_tx_task(void *arg)
{
    (void)arg;
    static uint8_t buf[1024];
    while (1) {
        size_t n = xStreamBufferReceive(g_usb_tx_sb, buf, sizeof(buf), pdMS_TO_TICKS(50));
        if (n == 0) {
            continue;
        }
        int fd = g_client_fd;
        if (fd < 0) {
            continue;
        }
        xSemaphoreTake(g_data_lock, portMAX_DELAY);
        if (g_client_fd == fd) {
            size_t off = 0;
            bool fail = false;
            while (off < n) {
                int sent = send(fd, buf + off, (int)(n - off), 0);
                if (sent <= 0) {
                    ESP_LOGE(TAG, "TCP send failed, errno=%d; closing client", errno);
                    fail = true;
                    break;
                }
                off += (size_t)sent;
                g_rx_bytes += (size_t)sent;
            }
            if (fail) {
                shutdown(fd, SHUT_RDWR);
            }
        }
        xSemaphoreGive(g_data_lock);
    }
}

static void handle_event(const cdc_acm_host_dev_event_data_t *event, void *user_ctx)
{
    (void)user_ctx;
    switch (event->type) {
    case CDC_ACM_HOST_ERROR:
        ESP_LOGE(TAG, "CDC-ACM error, err_no=%d", event->data.error);
        break;
    case CDC_ACM_HOST_DEVICE_DISCONNECTED:
        ESP_LOGW(TAG, "CP2102 disconnected; re-enumeration will start");
        xSemaphoreTake(g_lock, portMAX_DELAY);
        g_vcp = nullptr;
        g_motor_on = false;
        // 让 TCP 客户端断开；PC 端桥接脚本会自动重连，并在恢复后重发 SCAN
        shutdown_client_locked();
        xSemaphoreGive(g_lock);
        xSemaphoreGive(g_dev_disconnected_sem);
        break;
    case CDC_ACM_HOST_SERIAL_STATE:
        ESP_LOGI(TAG, "Serial state notif 0x%04X", event->data.serial_state.val);
        break;
    default:
        break;
    }
}

static void usb_lib_task(void *arg)
{
    (void)arg;
    while (1) {
        uint32_t event_flags;
        usb_host_lib_handle_events(portMAX_DELAY, &event_flags);
        if (event_flags & USB_HOST_LIB_EVENT_FLAGS_NO_CLIENTS) {
            ESP_ERROR_CHECK(usb_host_device_free_all());
        }
        if (event_flags & USB_HOST_LIB_EVENT_FLAGS_ALL_FREE) {
            ESP_LOGI(TAG, "USB: all devices freed, waiting reconnect");
        }
    }
}

// ---------- mDNS ----------
static void mdns_start(void)
{
    if (g_mdns_started) {
        return;
    }
    esp_err_t err = mdns_init();
    if (err != ESP_OK) {
        ESP_LOGW(TAG, "mDNS init failed: %s (DHCP IP + manual host still works)",
                 esp_err_to_name(err));
        return;
    }
    err = mdns_hostname_set(CONFIG_A1_MDNS_HOSTNAME);
    if (err == ESP_OK) {
        err = mdns_instance_name_set("A1 Lidar Bridge");
    }
    if (err == ESP_OK) {
        err = mdns_service_add(NULL, "_a1bridge", "_tcp", TCP_PORT, NULL, 0);
    }
    if (err != ESP_OK) {
        ESP_LOGW(TAG, "mDNS setup failed: %s", esp_err_to_name(err));
        return;
    }
    g_mdns_started = true;
    ESP_LOGI(TAG, "mDNS ready: %s.local:%u (service _a1bridge._tcp)",
             CONFIG_A1_MDNS_HOSTNAME, TCP_PORT);
}

// ---------- Wi-Fi 事件 + 退避重连 ----------
static void wifi_event_handler(void *arg, esp_event_base_t base,
                               int32_t id, void *event_data)
{
    (void)arg;
    if (base == WIFI_EVENT && id == WIFI_EVENT_STA_DISCONNECTED) {
        wifi_event_sta_disconnected_t *evt = (wifi_event_sta_disconnected_t *)event_data;
        g_wifi_connected = false;
        xEventGroupClearBits(g_wifi_evt, WIFI_CONNECTED_BIT);
        ESP_LOGW(TAG, "WiFi disconnected (reason=%d), retry queued", evt ? evt->reason : -1);

        // 断网时立即停电机、踢掉 TCP 客户端，避免 A1 空转
        xSemaphoreTake(g_lock, portMAX_DELAY);
        set_motor_locked(false);
        shutdown_client_locked();
        xSemaphoreGive(g_lock);

        xEventGroupSetBits(g_wifi_evt, WIFI_RETRY_BIT);
    } else if (base == IP_EVENT && id == IP_EVENT_STA_GOT_IP) {
        ip_event_got_ip_t *evt = (ip_event_got_ip_t *)event_data;
        snprintf(g_ip_str, sizeof(g_ip_str), IPSTR, IP2STR(&evt->ip_info.ip));
        g_wifi_connected = true;
        g_wifi_retry_count = 0;
        ESP_LOGI(TAG, "WiFi got DHCP IP: %s", g_ip_str);
        if (g_mdns_started) {
            ESP_LOGI(TAG, "TCP endpoint: %s.local:%u (or %s:%u)",
                     CONFIG_A1_MDNS_HOSTNAME, TCP_PORT, g_ip_str, TCP_PORT);
        } else {
            ESP_LOGI(TAG, "TCP endpoint: %s:%u (mDNS unavailable)", g_ip_str, TCP_PORT);
        }
        xEventGroupSetBits(g_wifi_evt, WIFI_CONNECTED_BIT);
    }
}

static void wifi_reconnect_task(void *arg)
{
    (void)arg;
    while (1) {
        xEventGroupWaitBits(g_wifi_evt, WIFI_RETRY_BIT, pdTRUE, pdFALSE, portMAX_DELAY);
        if (g_wifi_connected) {
            continue;
        }
        uint32_t shift = g_wifi_retry_count < 3 ? g_wifi_retry_count : 3;
        uint32_t delay_ms = 1000U << shift;   // 1s, 2s, 4s, 8s
        ESP_LOGI(TAG, "WiFi reconnect in %u ms", (unsigned)delay_ms);
        vTaskDelay(pdMS_TO_TICKS(delay_ms));
        if (!g_wifi_connected) {
            g_wifi_retry_count = g_wifi_retry_count + 1;
            esp_err_t err = esp_wifi_connect();
            if (err != ESP_OK) {
                ESP_LOGW(TAG, "esp_wifi_connect failed: %s", esp_err_to_name(err));
                xEventGroupSetBits(g_wifi_evt, WIFI_RETRY_BIT);
            }
        }
    }
}

static void wifi_init_sta(void)
{
    esp_err_t err = nvs_flash_init();
    if (err == ESP_ERR_NVS_NO_FREE_PAGES || err == ESP_ERR_NVS_NEW_VERSION_FOUND) {
        ESP_ERROR_CHECK(nvs_flash_erase());
        err = nvs_flash_init();
    }
    ESP_ERROR_CHECK(err);

    ESP_ERROR_CHECK(esp_netif_init());
    ESP_ERROR_CHECK(esp_event_loop_create_default());
    esp_netif_t *netif = esp_netif_create_default_wifi_sta();
    if (netif == NULL) {
        ESP_LOGE(TAG, "Failed to create default WiFi STA netif");
        abort();
    }
    esp_netif_set_hostname(netif, CONFIG_A1_MDNS_HOSTNAME);

    wifi_init_config_t cfg = WIFI_INIT_CONFIG_DEFAULT();
    ESP_ERROR_CHECK(esp_wifi_init(&cfg));
    ESP_ERROR_CHECK(esp_event_handler_instance_register(
        WIFI_EVENT, ESP_EVENT_ANY_ID, &wifi_event_handler, NULL, NULL));
    ESP_ERROR_CHECK(esp_event_handler_instance_register(
        IP_EVENT, IP_EVENT_STA_GOT_IP, &wifi_event_handler, NULL, NULL));

    wifi_config_t wifi_config = {};
    strncpy((char *)wifi_config.sta.ssid, CONFIG_A1_WIFI_SSID, sizeof(wifi_config.sta.ssid));
    strncpy((char *)wifi_config.sta.password, CONFIG_A1_WIFI_PASSWORD, sizeof(wifi_config.sta.password));
    wifi_config.sta.threshold.authmode = WIFI_AUTH_WPA2_PSK;

    ESP_ERROR_CHECK(esp_wifi_set_mode(WIFI_MODE_STA));
    ESP_ERROR_CHECK(esp_wifi_set_config(WIFI_IF_STA, &wifi_config));

    // 不调用 esp_netif_dhcpc_stop / esp_netif_set_ip_info：
    // 保持 esp_netif_create_default_wifi_sta() 默认的 DHCP client。
    ESP_ERROR_CHECK(esp_wifi_start());
    // 关闭 Wi-Fi modem sleep：默认省电模式会让发送出现 100~500ms 突发延迟，
    // 对 ~11.5KB/s 的连续扫描流就是可见的断流抖动。
    esp_err_t ps_err = esp_wifi_set_ps(WIFI_PS_NONE);
    if (ps_err != ESP_OK) {
        ESP_LOGW(TAG, "esp_wifi_set_ps(WIFI_PS_NONE) failed: %s", esp_err_to_name(ps_err));
    }
    mdns_start();
    ESP_LOGI(TAG, "WiFi connecting to SSID '%s' (DHCP)", CONFIG_A1_WIFI_SSID);
    ESP_ERROR_CHECK(esp_wifi_connect());
}

// ---------- TCP 服务端 ----------
static void handle_client(int fd)
{
    int ka = 1;
    setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &ka, sizeof(ka));
    int nd = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nd, sizeof(nd));
    struct timeval rtv = { .tv_sec = 10, .tv_usec = 0 };
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &rtv, sizeof(rtv));  // 半开连接10s无数据可检出

    xSemaphoreTake(g_lock, portMAX_DELAY);
    xStreamBufferReset(g_usb_tx_sb);
    g_client_fd = fd;
    // 新数据客户端接入：扫描节点解析器与时间戳事件队列归零，保证与 PC 端驱动从同一字节边界开始计数
    a1_scan_parser_reset();
    if (g_ts_queue) {
        xQueueReset(g_ts_queue);
    }
    // 电机默认不转：只有控制端口收到 "MOTOR ON"（网页“开始测量”）才启动
    ESP_LOGI(TAG, "[TCP] data client attached; motor stays %s until MOTOR ON",
             g_motor_on ? "ON" : "OFF");
    xSemaphoreGive(g_lock);

    uint8_t buf[512];
    while (1) {
        int n = recv(fd, buf, sizeof(buf), 0);
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            continue;  // recv 超时只是探活，连接仍在(驱动空闲时不发数据)
        }
        if (n <= 0) {
            if (n < 0) {
                ESP_LOGW(TAG, "TCP recv ended, errno=%d", errno);
            }
            break;
        }
        // 驱动下发 SCAN 命令(A5 20) 时 A1 会从响应头开始重新起流：解析器同步复位
        for (int i = 0; i + 1 < n; ++i) {
            if (buf[i] == 0xA5 && buf[i + 1] == 0x20) {
                a1_scan_parser_reset();
                if (g_ts_queue) {
                    xQueueReset(g_ts_queue);
                }
                break;
            }
        }
        xSemaphoreTake(g_lock, portMAX_DELAY);
        if (g_vcp) {
            // CdcAcmDevice::tx_blocking() 默认 timeout 只有 100ms，USB 偶发抖动时会返回
            // ESP_ERR_TIMEOUT 并整条丢弃命令；这里放宽到 1000ms 并重试，避免 A1 收不到命令。
            esp_err_t err = ESP_FAIL;
            for (int attempt = 1; attempt <= 3; attempt++) {
                err = g_vcp->tx_blocking(buf, (size_t)n, 1000);
                if (err == ESP_OK) {
                    break;
                }
                ESP_LOGW(TAG, "VCP tx attempt %d/3 failed: %s; retrying",
                         attempt, esp_err_to_name(err));
                vTaskDelay(pdMS_TO_TICKS(20));
                if (!g_vcp) {
                    break;
                }
            }
            if (err != ESP_OK) {
                ESP_LOGE(TAG, "VCP tx failed: %s (dropped %d bytes)", esp_err_to_name(err), n);
            } else {
                g_tx_bytes += (size_t)n;
            }
        }
        xSemaphoreGive(g_lock);
    }

    xSemaphoreTake(g_lock, portMAX_DELAY);
    xSemaphoreTake(g_data_lock, portMAX_DELAY);
    bool is_current = (g_client_fd == fd);
    if (is_current) {
        g_client_fd = -1;
        set_motor_locked(false);  // 当前客户端断开 -> 停电机(被替换的旧连接退出不停电机)
    }
    close(fd);
    xSemaphoreGive(g_data_lock);
    xSemaphoreGive(g_lock);
    ESP_LOGI(TAG, "[TCP] client disconnected%s", is_current ? ", motor stopped" : " (replaced)");
}

static void tcp_server_task(void *arg)
{
    (void)arg;
    while (1) {
        // 等 Wi-Fi 至少拿到一次 IP；之后即使换 IP，INADDR_ANY 监听也继续有效
        xEventGroupWaitBits(g_wifi_evt, WIFI_CONNECTED_BIT, pdFALSE, pdTRUE, portMAX_DELAY);

        int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
        if (listen_fd < 0) {
            ESP_LOGE(TAG, "socket failed, errno=%d", errno);
            vTaskDelay(pdMS_TO_TICKS(1000));
            continue;
        }
        int opt = 1;
        setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

        struct sockaddr_in addr;
        memset(&addr, 0, sizeof(addr));
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
        addr.sin_port = htons(TCP_PORT);

        if (bind(listen_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
            ESP_LOGE(TAG, "bind failed, errno=%d; retry", errno);
            close(listen_fd);
            vTaskDelay(pdMS_TO_TICKS(1000));
            continue;
        }
        if (listen(listen_fd, 1) < 0) {
            ESP_LOGE(TAG, "listen failed, errno=%d; retry", errno);
            close(listen_fd);
            vTaskDelay(pdMS_TO_TICKS(1000));
            continue;
        }
        ESP_LOGI(TAG, "[TCP] server listening on 0.0.0.0:%u (DHCP IP %s)",
                 TCP_PORT, g_ip_str);

        while (1) {
            int fd = accept(listen_fd, NULL, NULL);
            if (fd < 0) {
                ESP_LOGE(TAG, "accept failed, errno=%d", errno);
                vTaskDelay(pdMS_TO_TICKS(500));
                continue;
            }
            ESP_LOGI(TAG, "[TCP] client connected");
            // 新连接替换旧连接：旧客户端卡死(半开)时 recv 永不返回会堵死 accept，
            // 先 shutdown 旧 fd 让其 recv 退出，再在独立任务里处理新连接，accept 立刻回到监听。
            // 注意 handle_client 退出时会停电机并关 fd；仅当它仍是当前客户端时才清 g_client_fd。
            {
                xSemaphoreTake(g_lock, portMAX_DELAY);
                int old = g_client_fd;
                xSemaphoreGive(g_lock);
                if (old >= 0 && old != fd) { shutdown(old, SHUT_RDWR); ESP_LOGW(TAG, "[TCP] replacing old client fd=%d", old); }
            }
            xTaskCreate([](void *p) { handle_client((int)(intptr_t)p); vTaskDelete(NULL); },
                        "tcp_client", 6144, (void *)(intptr_t)fd, 5, NULL);
        }
    }
}

// ---------- 控制端口：ASCII 行协议（MOTOR ON / MOTOR OFF / STATUS / PING） ----------
static void ctrl_handle_client(int fd)
{
    char buf[128];
    size_t len = 0;
    while (1) {
        int n = recv(fd, buf + len, sizeof(buf) - 1 - len, 0);
        if (n <= 0) {
            break;
        }
        len += (size_t)n;
        buf[len] = '\0';
        char *line = buf;
        while (1) {
            char *nl = strchr(line, '\n');
            if (!nl) {
                break;
            }
            *nl = '\0';
            size_t l = strlen(line);
            while (l > 0 && (line[l - 1] == '\r' || line[l - 1] == ' ' || line[l - 1] == '\t')) {
                line[--l] = '\0';
            }
            char reply[96];
            if (strcasecmp(line, "MOTOR ON") == 0) {
                xSemaphoreTake(g_lock, portMAX_DELAY);
                set_motor_locked(true);
                bool on = g_motor_on;
                xSemaphoreGive(g_lock);
                snprintf(reply, sizeof(reply), on ? "OK MOTOR 1\n" : "ERR MOTOR_ON_FAILED\n");
                ESP_LOGI(TAG, "[CTRL] MOTOR ON -> %s", on ? "motor running" : "FAILED");
            } else if (strcasecmp(line, "MOTOR OFF") == 0) {
                xSemaphoreTake(g_lock, portMAX_DELAY);
                set_motor_locked(false);
                bool on = g_motor_on;
                xSemaphoreGive(g_lock);
                snprintf(reply, sizeof(reply), on ? "ERR MOTOR_OFF_FAILED\n" : "OK MOTOR 0\n");
                ESP_LOGI(TAG, "[CTRL] MOTOR OFF -> %s", on ? "FAILED" : "motor stopped");
            } else if (strcasecmp(line, "STATUS") == 0) {
                xSemaphoreTake(g_lock, portMAX_DELAY);
                int client = g_client_fd;
                bool vcp = g_vcp != nullptr;
                bool motor = g_motor_on;
                xSemaphoreGive(g_lock);
                snprintf(reply, sizeof(reply), "STATUS motor=%d client=%d vcp=%d wifi=%d ip=%s\n",
                         motor ? 1 : 0, client, vcp ? 1 : 0, g_wifi_connected ? 1 : 0, g_ip_str);
            } else if (strcasecmp(line, "PING") == 0) {
                snprintf(reply, sizeof(reply), "OK PONG\n");
            } else {
                snprintf(reply, sizeof(reply), "ERR UNKNOWN_CMD\n");
            }
            (void)send(fd, reply, strlen(reply), 0);
            line = nl + 1;
        }
        size_t rest = strlen(line);
        if (rest > 0) {
            memmove(buf, line, rest + 1);
        }
        len = rest;
        if (len >= sizeof(buf) - 1) {
            len = 0;   // 非法长行：丢弃
        }
    }
    shutdown(fd, SHUT_RDWR);
    close(fd);
}

static void ctrl_server_task(void *arg)
{
    (void)arg;
    while (1) {
        xEventGroupWaitBits(g_wifi_evt, WIFI_CONNECTED_BIT, pdFALSE, pdTRUE, portMAX_DELAY);

        int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
        if (listen_fd < 0) {
            ESP_LOGE(TAG, "[CTRL] socket failed, errno=%d", errno);
            vTaskDelay(pdMS_TO_TICKS(1000));
            continue;
        }
        int opt = 1;
        setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

        struct sockaddr_in addr;
        memset(&addr, 0, sizeof(addr));
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
        addr.sin_port = htons(CTRL_PORT);

        if (bind(listen_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
            ESP_LOGE(TAG, "[CTRL] bind failed, errno=%d; retry", errno);
            close(listen_fd);
            vTaskDelay(pdMS_TO_TICKS(1000));
            continue;
        }
        if (listen(listen_fd, 2) < 0) {
            ESP_LOGE(TAG, "[CTRL] listen failed, errno=%d; retry", errno);
            close(listen_fd);
            vTaskDelay(pdMS_TO_TICKS(1000));
            continue;
        }
        ESP_LOGI(TAG, "[CTRL] control server listening on 0.0.0.0:%u", CTRL_PORT);

        while (1) {
            int fd = accept(listen_fd, NULL, NULL);
            if (fd < 0) {
                ESP_LOGE(TAG, "[CTRL] accept failed, errno=%d", errno);
                vTaskDelay(pdMS_TO_TICKS(500));
                continue;
            }
            // 控制连接空闲 3s 自动关闭，避免一个挂起的客户端卡住控制端口
            struct timeval tv;
            tv.tv_sec = 3;
            tv.tv_usec = 0;
            setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
            ctrl_handle_client(fd);
        }
    }
}

// ---------- 采集时间戳端口 8891：给每个连上的客户端推 "T <seq> <esp_us>\n" ----------
static void ts_server_task(void *arg)
{
    (void)arg;
    while (1) {
        xEventGroupWaitBits(g_wifi_evt, WIFI_CONNECTED_BIT, pdFALSE, pdTRUE, portMAX_DELAY);

        int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
        if (listen_fd < 0) {
            ESP_LOGE(TAG, "[TS] socket failed, errno=%d", errno);
            vTaskDelay(pdMS_TO_TICKS(1000));
            continue;
        }
        int opt = 1;
        setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
        struct sockaddr_in addr;
        memset(&addr, 0, sizeof(addr));
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
        addr.sin_port = htons(TS_PORT);
        if (bind(listen_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0 ||
            listen(listen_fd, 2) < 0) {
            ESP_LOGE(TAG, "[TS] bind/listen failed, errno=%d; retry", errno);
            close(listen_fd);
            vTaskDelay(pdMS_TO_TICKS(1000));
            continue;
        }
        ESP_LOGI(TAG, "[TS] timestamp server listening on 0.0.0.0:%u", TS_PORT);

        while (1) {
            int fd = accept(listen_fd, NULL, NULL);
            if (fd < 0) {
                vTaskDelay(pdMS_TO_TICKS(300));
                continue;
            }
            int nd = 1;
            setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nd, sizeof(nd));
            if (g_ts_queue) {
                xQueueReset(g_ts_queue);   // 只推新的事件
            }
            ESP_LOGI(TAG, "[TS] timestamp client connected");
            bool alive = true;
            while (alive) {
                scan_ts_event_t ev;
                if (xQueueReceive(g_ts_queue, &ev, pdMS_TO_TICKS(1000)) != pdTRUE) {
                    continue;
                }
                char line[64];
                int len = snprintf(line, sizeof(line), "T %u %lld\n",
                                   (unsigned)ev.seq, (long long)ev.us);
                int off = 0;
                while (off < len) {
                    int n = send(fd, line + off, (size_t)(len - off), 0);
                    if (n <= 0) {
                        alive = false;
                        break;
                    }
                    off += n;
                }
                if (alive) {
                    g_ts_sent++;
                }
            }
            close(fd);
            ESP_LOGW(TAG, "[TS] timestamp client disconnected");
        }
    }
}

// ---------- 统计任务：每 10 秒打印一次流量 ----------
static void stats_task(void *arg)
{
    (void)arg;
    while (1) {
        vTaskDelay(pdMS_TO_TICKS(10000));
        xSemaphoreTake(g_lock, portMAX_DELAY);
        int client = g_client_fd;
        int vcp = g_vcp ? 1 : 0;
        xSemaphoreGive(g_lock);
        ESP_LOGI(TAG, "[STAT] A1->TCP=%u B, TCP->A1=%u B, rx_drop=%u, sb_drops=%d, sb_used=%u, client=%d, vcp=%d, wifi=%d, ip=%s, scan_events=%u, ts_sent=%u, ts_drop=%u",
                 (unsigned)g_rx_bytes, (unsigned)g_tx_bytes, (unsigned)g_rx_dropped_packets,
                 (int)g_rx_stream_drops, (unsigned)xStreamBufferBytesAvailable(g_usb_tx_sb),
                 client, vcp, g_wifi_connected ? 1 : 0, g_ip_str,
                 (unsigned)g_scan_events, (unsigned)g_ts_sent, (unsigned)g_ts_dropped);
    }
}

// ===== IMU relay + scan JSON (combined) =====
#include "esp_http_server.h"
#include "examples.h"
static httpd_handle_t g_http = nullptr;
static int g_phone_fd = -1, g_web_fd = -1;
static int g_web_fds[4] = {-1,-1,-1,-1};
static bool g_recording = false;
static volatile int64_t g_rec_start_us = 0;   // 本次录制开始时刻(看门狗判无字节)
static volatile int64_t g_last_retry_us = 0;  // 上次自动重试 scan 时刻(限频5s)
static volatile uint32_t g_retry_count = 0;   // 本次录制自动重试次数
// ===== 录制状态机：ESP 为唯一权威。boot_id 每次上电随机变(网页靠它发现ESP重启)，
// session 为本次录制会话号(客户端可带 sessionId，重复 start/stop 幂等回 ack) =====
static uint32_t g_boot_id = 0;
static volatile uint32_t g_session = 0;       // 当前/最近录制 sessionId(0=无)
static int16_t g_ranges_mm[360];
typedef struct { uint32_t seq; int64_t esp_ms; int16_t mm[360]; } scan_frame_t;
static QueueHandle_t g_scan_queue = nullptr;
static volatile uint32_t g_scan_dropped = 0;
static int64_t g_frame_start_ms = 0;
static bool g_ranges_init = false;
static const char RELAY_PAGE[] =
"<!doctype html><html lang=zh-CN><meta charset=utf-8><meta name=viewport content='width=device-width,initial-scale=1'><title>A1 IMU 控制 · 录制</title>\n"
"<style>\n"
"*{box-sizing:border-box}body{font-family:system-ui;background:#0b1220;color:#e6edf3;margin:0;padding:8px}\n"
"button,select,input{background:#111a2e;color:#e6edf3;border:1px solid #30405e;border-radius:6px;padding:7px 12px;font-size:14px;cursor:pointer}\n"
"button:active{background:#1b2947}.head{display:flex;align-items:center;gap:8px;flex-wrap:wrap}\n"
"h2{margin:0;font-size:20px}.badge{background:#7c3aed;color:#fff;border-radius:6px;padding:2px 8px;font-size:13px}\n"
"#st{font-size:13px;color:#9fb0c3}#calib{display:none;font-size:22px;font-weight:700;color:#0b1220;background:#fc3;border-radius:8px;padding:10px 14px;text-align:center;margin:6px 0}\n"
"#v6stat{font-size:14px;color:#c4b5fd;margin-top:4px}#lat{font-size:14px;color:#fc3}\n"
".togs{display:flex;gap:12px;align-items:center;flex-wrap:wrap;padding:6px 2px;font-size:13px;color:#cde}\n"
".togs label{cursor:pointer;display:inline-flex;gap:4px;align-items:center;white-space:nowrap}\n"
".togs input[type=checkbox]{width:15px;height:15px;cursor:pointer;padding:0}\n"
".togs select,.togs input[type=number]{padding:2px 4px;height:24px;font-size:13px}.togs input[type=number]{width:64px}\n"
".wrap{display:flex;gap:8px;align-items:flex-start}\n"
".col{flex:1;min-width:280px;display:flex;flex-direction:column;gap:4px}\n"
".lab{font-size:13px;color:#9fb0c3;padding:2px}.lab select{padding:2px 4px;font-size:13px;max-width:100%}\n"
"canvas.cv{width:100%;height:calc(100vh - 235px);min-height:340px;display:block;border-radius:6px;background:#050a14;touch-action:none;cursor:grab}\n"
".panel{width:300px;flex:none;background:#0b1220;border:1px solid #1d2947;border-radius:6px;font-size:13px;display:flex;flex-direction:column;max-height:calc(100vh - 205px)}\n"
".panel .cur{padding:10px 12px;border-bottom:1px solid #30405e;line-height:1.7;word-break:break-all}\n"
"#log{white-space:pre-wrap;font-size:12px;margin:0;padding:8px 12px;overflow:auto;flex:1;min-height:90px;color:#9fb0c3}\n"
"@media (max-width:760px){.wrap{flex-wrap:wrap}.col{min-width:100%}.panel{width:100%;max-height:none}canvas.cv{height:52vh;min-height:300px}}\n"
"</style>\n"
"<div class=head><h2>A1 IMU 控制</h2><span class=badge>V6实时建图</span><div id=st>手机未接通</div>\n"
"<button id=toggle>开始录制</button><button id=exp>导出 JSON</button>\n"
"<button onclick=loadEx(1)>示例1来回</button><button onclick=loadEx(2)>示例2倾斜</button><button onclick=loadEx(3)>示例3上下</button></div>\n"
"<div id=calib></div>\n"
"<div id=v6stat>V6: 等待数据（SO3+Deskew+高度带+ICP+LogOdds墙）</div>\n"
"<div id=lat>延迟: 等待数据</div>\n"
"<div class=togs>\n"
"<label title='旋转光束逐点对齐点生成，端点=最新生成点'><input type=checkbox id=sweepOn checked> 3D扫掠</label>\n"
"<label title='所选版本3D位姿轨迹线'><input type=checkbox id=trajOn checked> 3D轨迹</label>\n"
"<label title='开=全部帧叠加；关=只显示最近所选帧数，越旧越淡'><input type=checkbox id=overlayOn checked> 3D叠加</label>\n"
"<span id=overlayBox style='display:none'>最近 <select id=overlaySel><option>1</option><option>2</option><option selected>3</option><option>5</option><option>10</option><option>20</option><option value=custom>自定义</option></select> <input id=customFrames type=number min=1 max=999 value=3 style='display:none'> 帧淡出</span>\n"
"<button id=resetView title='只把3D视角方向转回初始角度，不重置数据和开关'>3D视角复位</button>\n"
"<label title='显示/隐藏2D墙长数字标签（只标长墙）'><input type=checkbox id=wallLabelOn checked> 墙长数字</label>\n"
"</div>\n"
"<div class=wrap>\n"
"<div class=col>\n"
"<div class=lab>版本选择 <select id=version><option value=v6 selected>V5 SO(3)+高度带+LogOdds墙·实时</option></select> · 2D 建图（墙紫线+墙长+轨迹）</div>\n"
"<canvas id=ver2 class=cv></canvas>\n"
"</div>\n"
"<div class=col>\n"
"<div class=lab>所选版本 3D（拖动旋转 / 滚轮缩放）</div>\n"
"<canvas id=ver3 class=cv></canvas>\n"
"</div>\n"
"<div class=panel>\n"
"<div class=cur>\n"
"<div><b id=cntInfo>已收 IMU 0 条 · A1 0 帧</b></div>\n"
"<div id=poseInfo>位姿 x 0 · y 0 · yaw 0°</div>\n"
"<div id=imuInfo>IMU pitch 0° · roll 0°<br>gyro 无 °/s<br>acc 无 m/s²</div>\n"
"<div id=wallInfo>墙段 0</div>\n"
"</div>\n"
"<pre id=log></pre>\n"
"</div>\n"
"</div>\n"
"<script>\n"
"// A1 V6 realtime (incremental JS port of fuse_v6.py core)\n"
"// Config-driven, reusable: createV6Live(cfg) -> {reset, feedImu, feedFrame, flush, state}\n"
"// Offline V6 differences (realtime): bias from still-detection instead of quietest-window,\n"
"// deskew fixed reverse/offset (verified on imu-5) instead of auto sweep, walls periodic.\n"
"(function (root) {\n"
"  'use strict';\n"
"  var DEF = {\n"
"    res: 0.03, ox: -9, oy: -9, W: 600, H: 600,\n"
"    alpha: 0.015, deskewReverse: true, deskewOffsetMs: 60, scanPeriodMs: 163,\n"
"    zFlat: 0.35, zTilt: 0.22, tiltSkipDeg: 50, minRange: 0.15, maxRange: 8,\n"
"    occThr: 1.8, mapThr: 1.2, sensorZ: 1.7, wallEveryMs: 2000\n"
"  };\n"
"  function qmul(a, b) {\n"
"    return [\n"
"      a[0]*b[0]-a[1]*b[1]-a[2]*b[2]-a[3]*b[3],\n"
"      a[0]*b[1]+a[1]*b[0]+a[2]*b[3]-a[3]*b[2],\n"
"      a[0]*b[2]-a[1]*b[3]+a[2]*b[0]+a[3]*b[1],\n"
"      a[0]*b[3]+a[1]*b[2]-a[2]*b[1]+a[3]*b[0]];\n"
"  }\n"
"  function qnorm(q) { var n = Math.hypot(q[0],q[1],q[2],q[3]) || 1; return [q[0]/n,q[1]/n,q[2]/n,q[3]/n]; }\n"
"  function qmat(q) {\n"
"    var w=q[0],x=q[1],y=q[2],z=q[3];\n"
"    return [\n"
"      [1-2*(y*y+z*z), 2*(x*y-z*w), 2*(x*z+y*w)],\n"
"      [2*(x*y+z*w), 1-2*(x*x+z*z), 2*(y*z-x*w)],\n"
"      [2*(x*z-y*w), 2*(y*z+x*w), 1-2*(x*x+y*y)]];\n"
"  }\n"
"  function qAlign(vFrom, vTo) {\n"
"    var d = vFrom[0]*vTo[0]+vFrom[1]*vTo[1]+vFrom[2]*vTo[2];\n"
"    if (d > 0.999999) return [1,0,0,0];\n"
"    if (d < -0.999999) return [0,1,0,0];\n"
"    var c = [vFrom[1]*vTo[2]-vFrom[2]*vTo[1], vFrom[2]*vTo[0]-vFrom[0]*vTo[2], vFrom[0]*vTo[1]-vFrom[1]*vTo[0]];\n"
"    return qnorm([1+d, c[0], c[1], c[2]]);\n"
"  }\n"
"  function slerp(a, b, t) {\n"
"    var d = a[0]*b[0]+a[1]*b[1]+a[2]*b[2]+a[3]*b[3];\n"
"    if (d < 0) { b = [-b[0],-b[1],-b[2],-b[3]]; d = -d; }\n"
"    if (d > 0.9995) return qnorm([a[0]+t*(b[0]-a[0]),a[1]+t*(b[1]-a[1]),a[2]+t*(b[2]-a[2]),a[3]+t*(b[3]-a[3])]);\n"
"    var th = Math.acos(Math.min(1,d)), s = Math.sin(th);\n"
"    var wa = Math.sin((1-t)*th)/s, wb = Math.sin(t*th)/s;\n"
"    return [wa*a[0]+wb*b[0], wa*a[1]+wb*b[1], wa*a[2]+wb*b[2], wa*a[3]+wb*b[3]];\n"
"  }\n"
"\n"
"  function createV6Live(cfgIn) {\n"
"    var cfg = {}; for (var k in DEF) cfg[k] = DEF[k];\n"
"    if (cfgIn) for (var k2 in cfgIn) cfg[k2] = cfgIn[k2];\n"
"    var S;\n"
"    function reset() {\n"
"      S = {\n"
"        q: null, upSign: 0, gRef: 9.8, bias: [0,0,0], biasN: 0, stillMs: 0,\n"
"        lastMono: 0, imuBuf: [], // {mono,q}\n"
"        x: 0, y: 0, dyaw: 0, traj: [], framePts: [], walls: [], doorways: [], theta0: 0,\n"
"        grid: new Float32Array(cfg.W * cfg.H),\n"
"        used: 0, skipped: {tilt:0, few:0, icp:0}, gaps: 0, lastEsp: 0, espOffset: null,\n"
"        pending: [], lastInl: 0, lastMed: 0, tiltDeg: 0, yawDisp: 0, pitch: 0, roll: 0,\n"
"        lastWallAt: 0, framesSeen: 0, procMs: 0\n"
"      };\n"
"    }\n"
"    reset();\n"
"\n"
"    function feedImu(list) {\n"
"      for (var i = 0; i < list.length; i++) {\n"
"        var r = list[i], gyro = r.gyro, acc = r.acc;\n"
"        var an = Math.hypot(acc[0], acc[1], acc[2]) || 9.8;\n"
"        if (!S.q) {\n"
"          S.upSign = acc[2] < 0 ? -1 : 1;\n"
"          var up0 = [S.upSign*acc[0]/an, S.upSign*acc[1]/an, S.upSign*acc[2]/an];\n"
"          S.q = qAlign(up0, [0,0,1]); S.gRef = an; S.lastMono = r.mono;\n"
"          S.imuBuf.push({mono: r.mono, q: S.q.slice()});\n"
"          continue;\n"
"        }\n"
"        var dt = (r.mono - S.lastMono) / 1000;\n"
"        // still-detection bias (replaces offline quietest window)\n"
"        var gn0 = Math.hypot(gyro[0]-S.bias[0], gyro[1]-S.bias[1], gyro[2]-S.bias[2]);\n"
"        if (gn0 < 4 && Math.abs(an - S.gRef) < 0.35 && dt > 0 && dt < 0.1) {\n"
"          S.stillMs += dt * 1000;\n"
"          if (S.stillMs > 300) {\n"
"            var w = S.biasN < 60 ? 1/(S.biasN+1) : 0.02;\n"
"            for (var a = 0; a < 3; a++) S.bias[a] += (gyro[a] - S.bias[a]) * w;\n"
"            S.biasN++;\n"
"          }\n"
"        } else S.stillMs = 0;\n"
"        if (dt > 0 && dt < 0.1) {\n"
"          var om = [(gyro[0]-S.bias[0])*Math.PI/180, (gyro[1]-S.bias[1])*Math.PI/180, (gyro[2]-S.bias[2])*Math.PI/180];\n"
"          var omn = Math.hypot(om[0], om[1], om[2]), ang = omn * dt;\n"
"          if (ang > 1e-9) {\n"
"            var s = Math.sin(ang/2) / omn;\n"
"            S.q = qnorm(qmul(S.q, [Math.cos(ang/2), om[0]*s, om[1]*s, om[2]*s]));\n"
"          }\n"
"          if (cfg.alpha > 0 && an > 1) {\n"
"            var upMeas = [S.upSign*acc[0]/an, S.upSign*acc[1]/an, S.upSign*acc[2]/an];\n"
"            var R = qmat(S.q);\n"
"            var upPred = [R[2][0], R[2][1], R[2][2]]; // R^T @ [0,0,1]\n"
"            var gn = Math.hypot(gyro[0]-S.bias[0], gyro[1]-S.bias[1], gyro[2]-S.bias[2]);\n"
"            var wgt = cfg.alpha * Math.exp(-Math.pow((an - S.gRef)/0.45, 2)) / (1 + Math.pow(gn/60, 2));\n"
"            var delta = [\n"
"              wgt*(upMeas[1]*upPred[2]-upMeas[2]*upPred[1]),\n"
"              wgt*(upMeas[2]*upPred[0]-upMeas[0]*upPred[2]),\n"
"              wgt*(upMeas[0]*upPred[1]-upMeas[1]*upPred[0])];\n"
"            var da = Math.hypot(delta[0], delta[1], delta[2]);\n"
"            if (da > 1e-12) {\n"
"              var s2 = Math.sin(da/2) / da;\n"
"              S.q = qnorm(qmul(S.q, [Math.cos(da/2), delta[0]*s2, delta[1]*s2, delta[2]*s2]));\n"
"            }\n"
"          }\n"
"        }\n"
"        S.lastMono = r.mono;\n"
"        S.imuBuf.push({mono: r.mono, q: S.q.slice()});\n"
"      }\n"
"      // keep last 6s of attitude history\n"
"      var cut = S.lastMono - 6000;\n"
"      var drop = 0; while (drop < S.imuBuf.length && S.imuBuf[drop].mono < cut) drop++;\n"
"      if (drop > 0) S.imuBuf.splice(0, drop);\n"
"      drainPending(false);\n"
"    }\n"
"\n"
"    function quatAt(t) {\n"
"      var buf = S.imuBuf;\n"
"      if (!buf.length) return [1,0,0,0];\n"
"      if (t <= buf[0].mono) return buf[0].q;\n"
"      if (t >= buf[buf.length-1].mono) return buf[buf.length-1].q;\n"
"      var lo = 0, hi = buf.length - 1;\n"
"      while (lo < hi) { var mid = (lo+hi)>>1; if (buf[mid].mono < t) lo = mid+1; else hi = mid; }\n"
"      var b = buf[lo], a = buf[lo-1];\n"
"      var f = (t - a.mono) / Math.max(1e-6, b.mono - a.mono);\n"
"      return slerp(a.q, b.q, Math.min(1, Math.max(0, f)));\n"
"    }\n"
"\n"
"    function feedFrame(f) { S.pending.push(f); drainPending(false); }\n"
"    function flush() { drainPending(true); extractWalls(); }\n"
"    function drainPending(force) {\n"
"      while (S.pending.length) {\n"
"        var f = S.pending[0];\n"
"        var pm = f.phone_mono, esp = f.frame && f.frame.esp_ms;\n"
"        // ESP clock lower-envelope sync (realtime version of sync_esp_clock)\n"
"        var pmClean = pm;\n"
"        if (typeof esp === 'number') {\n"
"          var off = pm - esp;\n"
"          if (S.espOffset === null || off < S.espOffset) S.espOffset = off;\n"
"          else S.espOffset += 0.02; // slow decay so envelope can rise\n"
"          pmClean = esp + S.espOffset;\n"
"        }\n"
"        var tEnd = pmClean + cfg.deskewOffsetMs;\n"
"        if (!force && S.lastMono && S.lastMono < tEnd && S.pending.length < 4) break; // wait IMU catch up\n"
"        S.pending.shift();\n"
"        processFrame(f, pmClean, esp);\n"
"      }\n"
"    }\n"
"\n"
"    function deskew(f, pmClean) {\n"
"      var ranges = (f.frame && f.frame.data && f.frame.data.ranges) || [];\n"
"      var n = ranges.length, tEnd = pmClean + cfg.deskewOffsetMs;\n"
"      var Rref = qmat(quatAt(tEnd));\n"
"      var tilt = Math.acos(Math.min(1, Math.abs(Rref[2][2]))) * 180/Math.PI;\n"
"      var pts = [];\n"
"      for (var k = 0; k < n; k++) {\n"
"        var v = ranges[k];\n"
"        if (!v || !(v > cfg.minRange && v < cfg.maxRange)) continue;\n"
"        var kk = cfg.deskewReverse ? (n - 1 - k) : k;\n"
"        var ti = tEnd - cfg.scanPeriodMs + (kk / Math.max(1, n)) * cfg.scanPeriodMs;\n"
"        var R = qmat(quatAt(ti));\n"
"        var ang = k * 2*Math.PI / Math.max(1, n);\n"
"        var lx = Math.sin(ang)*v, ly = Math.cos(ang)*v;\n"
"        pts.push([\n"
"          R[0][0]*lx + R[0][1]*ly,\n"
"          R[1][0]*lx + R[1][1]*ly,\n"
"          R[2][0]*lx + R[2][1]*ly]);\n"
"      }\n"
"      // display heading from forward vector\n"
"      var fw = [Rref[0][1], Rref[1][1], Rref[2][1]];\n"
"      var rt = [Rref[0][0], Rref[1][0], Rref[2][0]];\n"
"      var c = Math.cos(S.dyaw), s = Math.sin(S.dyaw);\n"
"      var fwx = c*fw[0]-s*fw[1], fwy = s*fw[0]+c*fw[1];\n"
"      S.yawDisp = Math.atan2(fwx, fwy);\n"
"      S.pitch = Math.asin(Math.max(-1, Math.min(1, fw[2]))) * 180/Math.PI;\n"
"      S.roll = Math.asin(Math.max(-1, Math.min(1, rt[2]))) * 180/Math.PI;\n"
"      return {pts: pts, tilt: tilt};\n"
"    }\n"
"\n"
"    function mapHash() {\n"
"      var cell = 0.12, hash = {}, pts = [];\n"
"      for (var iy = 0; iy < cfg.H; iy++) {\n"
"        var row = iy * cfg.W;\n"
"        for (var ix = 0; ix < cfg.W; ix++) {\n"
"          if (S.grid[row+ix] > cfg.mapThr) {\n"
"            var px = cfg.ox + (ix+0.5)*cfg.res, py = cfg.oy + (iy+0.5)*cfg.res;\n"
"            pts.push([px, py]);\n"
"            var key = Math.floor(px/cell) + ',' + Math.floor(py/cell);\n"
"            (hash[key] = hash[key] || []).push(pts.length-1);\n"
"          }\n"
"        }\n"
"      }\n"
"      return {pts: pts, hash: hash, cell: cell};\n"
"    }\n"
"    function nn(map, x, y, maxD) {\n"
"      var cell = map.cell, cx = Math.floor(x/cell), cy = Math.floor(y/cell);\n"
"      var best = -1, bestD2 = maxD*maxD, ringMax = Math.ceil(maxD/cell);\n"
"      for (var ring = 0; ring <= ringMax; ring++) {\n"
"        for (var dx = -ring; dx <= ring; dx++) for (var dy = -ring; dy <= ring; dy++) {\n"
"          if (Math.max(Math.abs(dx), Math.abs(dy)) !== ring) continue;\n"
"          var arr = map.hash[(cx+dx)+','+(cy+dy)]; if (!arr) continue;\n"
"          for (var i = 0; i < arr.length; i++) {\n"
"            var p = map.pts[arr[i]], ddx = p[0]-x, ddy = p[1]-y, d2 = ddx*ddx+ddy*ddy;\n"
"            if (d2 < bestD2) { bestD2 = d2; best = arr[i]; }\n"
"          }\n"
"        }\n"
"        if (best >= 0 && ring*cell > Math.sqrt(bestD2)) break;\n"
"      }\n"
"      return best < 0 ? null : {idx: best, dist: Math.sqrt(bestD2)};\n"
"    }\n"
"\n"
"    function icp(pts, map, x, y, dyaw, maxDt) {\n"
"      maxDt = maxDt || 0.35;\n"
"      var tx = x, ty = y, ta = dyaw;\n"
"      var sub = pts.filter(function (_, i) { return i % 2 === 0; });\n"
"      for (var it = 0; it < 15; it++) {\n"
"        var c = Math.cos(ta), s = Math.sin(ta), thr = it < 6 ? 0.25 : 0.10;\n"
"        var A = [], B = [];\n"
"        for (var i = 0; i < sub.length; i++) {\n"
"          var px = c*sub[i][0]-s*sub[i][1]+tx, py = s*sub[i][0]+c*sub[i][1]+ty;\n"
"          var m = nn(map, px, py, thr);\n"
"          if (m) { A.push([px, py]); B.push(map.pts[m.idx]); }\n"
"        }\n"
"        if (A.length < 25) break;\n"
"        var cax=0,cay=0,cbx=0,cby=0;\n"
"        A.forEach(function(p){cax+=p[0];cay+=p[1];}); B.forEach(function(p){cbx+=p[0];cby+=p[1];});\n"
"        cax/=A.length; cay/=A.length; cbx/=B.length; cby/=B.length;\n"
"        var cross=0, dot=0;\n"
"        for (var j = 0; j < A.length; j++) {\n"
"          var ax=A[j][0]-cax, ay=A[j][1]-cay, bx=B[j][0]-cbx, by=B[j][1]-cby;\n"
"          cross += ax*by-ay*bx; dot += ax*bx+ay*by;\n"
"        }\n"
"        var da = Math.max(-0.12, Math.min(0.12, Math.atan2(cross, dot)));\n"
"        ta += da;\n"
"        var c2=Math.cos(da), s2=Math.sin(da);\n"
"        var tnx = c2*tx - s2*ty + (cbx - (c2*cax - s2*cay));\n"
"        var tny = s2*tx + c2*ty + (cby - (s2*cax + c2*cay));\n"
"        var dx = tnx-tx, dy = tny-ty, step = Math.hypot(dx, dy);\n"
"        if (step > maxDt) { dx *= maxDt/step; dy *= maxDt/step; }\n"
"        tx += dx; ty += dy;\n"
"      }\n"
"      var cc = Math.cos(ta), ss = Math.sin(ta), wpts = [], dists = [], inl = 0;\n"
"      for (var k = 0; k < pts.length; k++) {\n"
"        var wx = cc*pts[k][0]-ss*pts[k][1]+tx, wy = ss*pts[k][0]+cc*pts[k][1]+ty;\n"
"        wpts.push([wx, wy, pts[k][2]]);\n"
"        var mm = nn(map, wx, wy, 1.0);\n"
"        var d = mm ? mm.dist : 1.0; dists.push(d); if (d < 0.08) inl++;\n"
"      }\n"
"      dists.sort(function(a,b){return a-b;});\n"
"      return {x:tx, y:ty, dyaw:ta, med: dists.length?dists[dists.length>>1]:0,\n"
"              inl: pts.length?inl/pts.length:0, wpts:wpts};\n"
"    }\n"
"\n"
"    function coarse(pts, map, x, y, dyaw, rad) {\n"
"      var sub = pts.filter(function (_, i) { return i % 5 === 0; });\n"
"      var best = {sc:-1, x:x, y:y, a:dyaw};\n"
"      for (var ddeg = -25; ddeg <= 25; ddeg += 5) {\n"
"        var a = dyaw + ddeg*Math.PI/180, c = Math.cos(a), s = Math.sin(a);\n"
"        var rp = sub.map(function(p){return [c*p[0]-s*p[1], s*p[0]+c*p[1]];});\n"
"        for (var ddx = -rad; ddx <= rad+1e-6; ddx += 0.2)\n"
"          for (var ddy = -rad; ddy <= rad+1e-6; ddy += 0.2) {\n"
"            var hit = 0;\n"
"            for (var i = 0; i < rp.length; i++)\n"
"              if (nn(map, rp[i][0]+x+ddx, rp[i][1]+y+ddy, 0.12)) hit++;\n"
"            var sc = rp.length ? hit/rp.length : 0;\n"
"            if (sc > best.sc) best = {sc:sc, x:x+ddx, y:y+ddy, a:a};\n"
"          }\n"
"      }\n"
"      return best;\n"
"    }\n"
"\n"
"    function rayUpdate(x0, y0, wpts, wHit, wMiss) {\n"
"      var cx = Math.floor((x0-cfg.ox)/cfg.res), cy = Math.floor((y0-cfg.oy)/cfg.res);\n"
"      if (!(cx>=0 && cx<cfg.W && cy>=0 && cy<cfg.H)) return;\n"
"      var miss = {}, hits = [];\n"
"      wpts.forEach(function(p){\n"
"        var ex = Math.floor((p[0]-cfg.ox)/cfg.res), ey = Math.floor((p[1]-cfg.oy)/cfg.res);\n"
"        var dx = ex-cx, dy = ey-cy, ln = Math.hypot(dx, dy);\n"
"        if (ln > 2) {\n"
"          var ex2 = Math.round(cx + dx*(ln-1.5)/ln), ey2 = Math.round(cy + dy*(ln-1.5)/ln);\n"
"          var steps = Math.max(Math.abs(ex2-cx), Math.abs(ey2-cy));\n"
"          for (var i = 0; i <= steps; i++) {\n"
"            var mx = Math.round(cx + (ex2-cx)*i/steps), my = Math.round(cy + (ey2-cy)*i/steps);\n"
"            if (mx>=0 && mx<cfg.W && my>=0 && my<cfg.H) miss[my*cfg.W+mx] = 1;\n"
"          }\n"
"        }\n"
"        if (ex>=0 && ex<cfg.W && ey>=0 && ey<cfg.H) hits.push(ey*cfg.W+ex);\n"
"      });\n"
"      for (var key in miss) S.grid[key] -= wMiss;\n"
"      hits.forEach(function(idx){ S.grid[idx] += wHit; });\n"
"      for (var i = 0; i < S.grid.length; i++)\n"
"        if (S.grid[i] > 8) S.grid[i] = 8; else if (S.grid[i] < -4) S.grid[i] = -4;\n"
"    }\n"
"\n"
"    function processFrame(f, pmClean, esp) {\n"
"      var t0 = Date.now();\n"
"      S.framesSeen++;\n"
"      var fr = deskew(f, pmClean);\n"
"      S.tiltDeg = fr.tilt;\n"
"      var espDt = (typeof esp === 'number' && S.lastEsp) ? esp - S.lastEsp : 0;\n"
"      if (typeof esp === 'number') S.lastEsp = esp;\n"
"      if (fr.tilt > cfg.tiltSkipDeg) { S.skipped.tilt++; S.traj.push([S.x,S.y,S.dyaw]); return; }\n"
"      var zb = fr.tilt < 15 ? cfg.zFlat : cfg.zTilt;\n"
"      var use = fr.pts.filter(function(p){ return Math.abs(p[2]) <= zb; });\n"
"      if (use.length < 40) { S.skipped.few++; S.traj.push([S.x,S.y,S.dyaw]); return; }\n"
"      var map = mapHash(), wpts;\n"
"      if (map.pts.length >= 80) {\n"
"        var r = icp(use, map, S.x, S.y, S.dyaw);\n"
"        if (r.inl < 0.55 || espDt > 400) {\n"
"          if (espDt > 400) S.gaps++;\n"
"          var co = coarse(use, map, S.x, S.y, S.dyaw, espDt > 400 ? 0.8 : 0.35);\n"
"          r = icp(use, map, co.x, co.y, co.a, 0.60);\n"
"        }\n"
"        if (r.inl < 0.45 && S.used >= 8) {\n"
"          S.skipped.icp++; S.traj.push([S.x,S.y,S.dyaw]); return;\n"
"        }\n"
"        S.x = r.x; S.y = r.y; S.dyaw = r.dyaw; S.lastInl = r.inl; S.lastMed = r.med; wpts = r.wpts;\n"
"      } else {\n"
"        var c = Math.cos(S.dyaw), s = Math.sin(S.dyaw);\n"
"        wpts = use.map(function(p){ return [c*p[0]-s*p[1]+S.x, s*p[0]+c*p[1]+S.y, p[2]]; });\n"
"      }\n"
"      var wsc = fr.tilt <= 18 ? 1.0 : 0.45;\n"
"      rayUpdate(S.x, S.y, wpts, 0.90*wsc, 0.20*wsc);\n"
"      S.used++;\n"
"      S.framePts.push(wpts.map(function(p){ return [p[0], p[1], p[2]+cfg.sensorZ]; }));\n"
"      if (S.framePts.length > 400) S.framePts.splice(0, S.framePts.length-400);\n"
"      S.traj.push([S.x, S.y, S.dyaw]);\n"
"      S.procMs = S.procMs*0.8 + (Date.now()-t0)*0.2;\n"
"      if (Date.now() - S.lastWallAt > cfg.wallEveryMs) { S.lastWallAt = Date.now(); extractWalls(); }\n"
"    }\n"
"\n"
"    function extractWalls() {\n"
"      var res = cfg.res, occ = [];\n"
"      for (var iy = 0; iy < cfg.H; iy++) for (var ix = 0; ix < cfg.W; ix++) {\n"
"        if (S.grid[iy*cfg.W+ix] <= cfg.occThr) continue;\n"
"        var nb = 0;\n"
"        for (var dy = -1; dy <= 1; dy++) for (var dx = -1; dx <= 1; dx++) {\n"
"          var jx = ix+dx, jy = iy+dy;\n"
"          if (jx>=0 && jx<cfg.W && jy>=0 && jy<cfg.H && S.grid[jy*cfg.W+jx] > cfg.occThr) nb++;\n"
"        }\n"
"        if (nb >= 2) occ.push([(ix+0.5)*res, (iy+0.5)*res]);\n"
"      }\n"
"      if (occ.length < 50) { S.walls = []; return; }\n"
"      var sub = occ.filter(function(_,i){ return i % Math.max(1, Math.floor(occ.length/4000)) === 0; });\n"
"      function score(th) {\n"
"        var c = Math.cos(th), s = Math.sin(th), b0 = {}, b1 = {}, sc = 0, k;\n"
"        sub.forEach(function(p){\n"
"          var i0 = Math.floor((p[0]*c+p[1]*s)/res), i1 = Math.floor((-p[0]*s+p[1]*c)/res);\n"
"          b0[i0] = (b0[i0]||0)+1; b1[i1] = (b1[i1]||0)+1;\n"
"        });\n"
"        for (k in b0) sc += b0[k]*b0[k];\n"
"        for (k in b1) sc += b1[k]*b1[k];\n"
"        return sc;\n"
"      }\n"
"      var bestSc = -1, bestTh = 0, deg;\n"
"      for (deg = -45; deg < 45; deg += 0.5) {\n"
"        var sc1 = score(deg*Math.PI/180);\n"
"        if (sc1 > bestSc) { bestSc = sc1; bestTh = deg*Math.PI/180; }\n"
"      }\n"
"      for (deg = -0.5; deg <= 0.51; deg += 0.1) {\n"
"        var th = bestTh + deg*Math.PI/180, sc2 = score(th);\n"
"        if (sc2 > bestSc) { bestSc = sc2; bestTh = th; }\n"
"      }\n"
"      S.theta0 = bestTh*180/Math.PI;\n"
"      var c = Math.cos(-bestTh), s = Math.sin(-bestTh);\n"
"      var rot = occ.map(function(p){ return [p[0]*c-p[1]*s, p[0]*s+p[1]*c]; });\n"
"      var minx = Math.min.apply(null, rot.map(function(p){return p[0];}));\n"
"      var miny = Math.min.apply(null, rot.map(function(p){return p[1];}));\n"
"      var cellSet = {};\n"
"      rot.forEach(function(p){\n"
"        cellSet[Math.floor((p[1]-miny)/res)+','+Math.floor((p[0]-minx)/res)] = 1;\n"
"      });\n"
"      function bandRuns(transpose) {\n"
"        var bridge = Math.max(1, Math.round(0.28/res)), rows = {};\n"
"        Object.keys(cellSet).forEach(function(key){\n"
"          var parts = key.split(','), yv = +parts[0], xv = +parts[1];\n"
"          var r = transpose ? xv : yv, col = transpose ? yv : xv;\n"
"          (rows[r] = rows[r] || []).push(col);\n"
"        });\n"
"        var rowRuns = [];\n"
"        Object.keys(rows).forEach(function(r){\n"
"          var cols = rows[r].sort(function(a,b){return a-b;}), st = 0;\n"
"          for (var i = 1; i <= cols.length; i++) {\n"
"            if (i === cols.length || cols[i]-cols[i-1] > bridge+1) {\n"
"              var lo = cols[st], hi = cols[i-1], n = i-st;\n"
"              if (hi-lo+1 >= 5 && n >= 0.35*(hi-lo+1)) rowRuns.push([+r, lo, hi, n]);\n"
"              st = i;\n"
"            }\n"
"          }\n"
"        });\n"
"        rowRuns.sort(function(a,b){return b[3]-a[3];});\n"
"        var mrows = Math.max(1, Math.round(0.18/res));\n"
"        var used = rowRuns.map(function(){return false;}), out = [];\n"
"        for (var i = 0; i < rowRuns.length; i++) {\n"
"          if (used[i]) continue;\n"
"          var grp = [rowRuns[i]]; used[i] = true;\n"
"          var changed = true;\n"
"          while (changed) {\n"
"            changed = false;\n"
"            var lo2 = Math.min.apply(null, grp.map(function(z){return z[1];}));\n"
"            var hi2 = Math.max.apply(null, grp.map(function(z){return z[2];}));\n"
"            var tot0 = grp.reduce(function(a,z){return a+z[3];},0);\n"
"            var cy = grp.reduce(function(a,z){return a+z[0]*z[3];},0)/tot0;\n"
"            for (var j = 0; j < rowRuns.length; j++) {\n"
"              if (used[j] || Math.abs(rowRuns[j][0]-cy) > mrows) continue;\n"
"              var ov = Math.min(hi2, rowRuns[j][2]) - Math.max(lo2, rowRuns[j][1]);\n"
"              if (ov >= -bridge) { grp.push(rowRuns[j]); used[j] = true; changed = true; }\n"
"            }\n"
"          }\n"
"          var colHits = {};\n"
"          grp.forEach(function(g){\n"
"            (rows[g[0]]||[]).forEach(function(col){\n"
"              if (col >= g[1] && col <= g[2]) colHits[col] = (colHits[col]||0)+1;\n"
"            });\n"
"          });\n"
"          var tot = grp.reduce(function(a,z){return a+z[3];},0);\n"
"          var cy2 = grp.reduce(function(a,z){return a+z[0]*z[3];},0)/tot;\n"
"          var rms = Math.sqrt(grp.reduce(function(a,z){return a+Math.pow(z[0]-cy2,2)*z[3];},0)/tot)*res*100;\n"
"          var scols = Object.keys(colHits).map(Number).sort(function(a,b){return a-b;});\n"
"          var st2 = 0;\n"
"          for (var k = 1; k <= scols.length; k++) {\n"
"            if (k === scols.length || scols[k]-scols[k-1] > bridge+1) {\n"
"              var lo3 = scols[st2], hi3 = scols[k-1], len = (hi3-lo3+1)*res;\n"
"              if (len >= 0.45) {\n"
"                var sup = 0; for (var m = st2; m < k; m++) sup += colHits[scols[m]];\n"
"                out.push([(cy2+0.5)*res, lo3*res, (hi3+1)*res, rms, sup]);\n"
"              }\n"
"              st2 = k;\n"
"            }\n"
"          }\n"
"        }\n"
"        return out;\n"
"      }\n"
"      var segs = [];\n"
"      bandRuns(false).forEach(function(r){ segs.push([minx+r[1], miny+r[0], minx+r[2], miny+r[0], true, r[3], r[4]]); });\n"
"      bandRuns(true).forEach(function(r){ segs.push([minx+r[0], miny+r[1], minx+r[0], miny+r[2], false, r[3], r[4]]); });\n"
"      // corner snap / overhang trim\n"
"      segs.forEach(function(a){\n"
"        segs.forEach(function(b){\n"
"          if (a[4] === b[4]) return;\n"
"          var ix = b[0] && a[4] ? b[0] : a[0]; ix = a[4] ? b[0] : a[0];\n"
"          var iy = a[4] ? a[1] : b[1];\n"
"          var along = a[4] ? ix : iy;\n"
"          var lo = a[4] ? a[0] : a[1], hi = a[4] ? a[2] : a[3];\n"
"          var blo = b[4] ? b[0] : b[1], bhi = b[4] ? b[2] : b[3];\n"
"          var cross = a[4] ? iy : ix;\n"
"          if (!(blo-0.30 <= cross && cross <= bhi+0.30)) return;\n"
"          if (lo-0.30 <= along && along <= lo+0.30 && along < hi-0.27) { if (a[4]) a[0]=ix; else a[1]=iy; }\n"
"          else if (hi-0.30 <= along && along <= hi+0.30 && along > lo+0.27) { if (a[4]) a[2]=ix; else a[3]=iy; }\n"
"        });\n"
"      });\n"
"      segs = segs.filter(function(z){ return Math.hypot(z[2]-z[0], z[3]-z[1]) >= 0.45; });\n"
"      var c2 = Math.cos(bestTh), s2 = Math.sin(bestTh);\n"
"      function back(x, y) { return [cfg.ox + x*c2 - y*s2, cfg.oy + x*s2 + y*c2]; }\n"
"      S.walls = segs.map(function(z){\n"
"        var p1 = back(z[0], z[1]), p2 = back(z[2], z[3]);\n"
"        return {start:p1, end:p2, length_m: Math.hypot(p2[0]-p1[0], p2[1]-p1[1]),\n"
"                rms_cm: z[5], support_pts: z[6]};\n"
"      }).sort(function(a,b){return b.length_m-a.length_m;});\n"
"      S.walls.forEach(function(w,i){ w.id = 'W'+(i+1); });\n"
"    }\n"
"\n"
"    function occupiedPts() {\n"
"      var pts = [];\n"
"      for (var iy = 0; iy < cfg.H; iy++) for (var ix = 0; ix < cfg.W; ix++)\n"
"        if (S.grid[iy*cfg.W+ix] > cfg.occThr)\n"
"          pts.push([cfg.ox+(ix+0.5)*cfg.res, cfg.oy+(iy+0.5)*cfg.res]);\n"
"      return pts;\n"
"    }\n"
"\n"
"    return {\n"
"      reset: reset, feedImu: feedImu, feedFrame: feedFrame, flush: flush,\n"
"      extractWalls: extractWalls, occupiedPts: occupiedPts,\n"
"      state: function(){ return S; }, cfg: cfg\n"
"    };\n"
"  }\n"
"  root.createV6Live = createV6Live;\n"
"  if (typeof module !== 'undefined' && module.exports) module.exports = {createV6Live: createV6Live};\n"
"})(typeof window !== 'undefined' ? window : globalThis);\n"
"\n"
"// A1 四画布视图组件（录制页即时 / 预览页回放共用同一布局逻辑）\n"
"// 配置化、与项目解耦：createA1View(cfg) -> {reset, setOptions, resetView, draw, bind}\n"
"// cfg.ids: {raw2,raw3,ver2,ver3} canvas id；其余颜色/阈值/缩放全走 cfg，换项目只改配置。\n"
"// draw(state): state = {\n"
"//   rawFrames: [[[x,y,z],...],...] 传感器系逐帧点, verFrames: 同上世界系,\n"
"//   occ: [[x,y]...] 占据栅格点, walls: [{id,start:[x,y],end:[x,y],length_m}],\n"
"//   traj: [[x,y]...], pose: {x,y,yaw(rad),pitch(deg),roll(deg)} }\n"
"(function (root) {\n"
"  'use strict';\n"
"  var DEF = {\n"
"    ids: { raw2: 'raw2', raw3: 'raw3', ver2: 'ver2', ver3: 'ver3' },\n"
"    sensorZ: 1.7, bg: '#050a14', grid: '#1d2947',\n"
"    rawColor: '#e3b341', verColor: '#2ea043', occColor: '#1d5c38',\n"
"    wallColor: '#c084fc', trajColor: '#e3b341', sweepColor: '#00e5ff',\n"
"    northColor: '#ff3b30', northLabel: '2D上', imuLabel: 'IMU',\n"
"    defaultRot: { a: 0, e: 0.9 }, minE: 0.35, maxE: 1.35,\n"
"    pad: 0.35, minSpan: 2.2, smooth: 0.3, maxScale: 400,\n"
"    minWallLabelLen: 1.0, maxWallLabels: 6, wallLabelOn: true,\n"
"    sweepOn: true, trajOn: true, overlayOn: true, overlayFrames: 3,\n"
"    sweepTrail: 12, minAlpha: 0.06, drawStride: 1, maxDrawPts: 10000, maxOccPts: 8000,\n"
"    recentFrames2D: 15, dprCap: 1.25\n"
"  };\n"
"\n"
"  function createA1View(cfgIn) {\n"
"    var cfg = {}, k;\n"
"    for (k in DEF) cfg[k] = DEF[k];\n"
"    if (cfgIn) for (k in cfgIn) cfg[k] = cfgIn[k];\n"
"    var opt = { sweepOn: cfg.sweepOn, trajOn: cfg.trajOn, overlayOn: cfg.overlayOn,\n"
"                overlayFrames: cfg.overlayFrames, wallLabelOn: cfg.wallLabelOn };\n"
"    var rot = { a: cfg.defaultRot.a, e: cfg.defaultRot.e };\n"
"    var zoom2 = 1, z3 = 1, fit = {}; // 每画布平滑后的 {cx,cy,sc}\n"
"\n"
"    function el(id) { return typeof document !== 'undefined' ? document.getElementById(id) : null; }\n"
"    function reset() { fit = {}; }\n"
"    function setOptions(o) { if (o) for (var k2 in o) opt[k2] = o[k2]; }\n"
"    function resetView() { rot.a = cfg.defaultRot.a; rot.e = cfg.defaultRot.e; } // 只回视角，不动数据/缩放/开关\n"
"    function clampRot() { rot.e = Math.min(cfg.maxE, Math.max(cfg.minE, rot.e)); }\n"
"\n"
"    // 自适应 bounds：目标中心/比例由点集算，平滑趋近防抖；首次或跳变过大直接吸附\n"
"    function fitTo(key, W, H, bounds, zoom) {\n"
"      var spanX = Math.max(cfg.minSpan, bounds[2] - bounds[0] + cfg.pad * 2);\n"
"      var spanY = Math.max(cfg.minSpan, bounds[3] - bounds[1] + cfg.pad * 2);\n"
"      var tcx = (bounds[0] + bounds[2]) / 2, tcy = (bounds[1] + bounds[3]) / 2;\n"
"      var tsc = Math.min(cfg.maxScale, Math.min(W / spanX, H / spanY)) * zoom;\n"
"      var f = fit[key];\n"
"      if (!f || Math.abs(tcx - f.cx) > spanX * 0.5 || Math.abs(tcy - f.cy) > spanY * 0.5 || tsc > f.sc * 1.8 || tsc < f.sc / 1.8) {\n"
"        fit[key] = { cx: tcx, cy: tcy, sc: tsc };\n"
"      } else {\n"
"        var s = cfg.smooth;\n"
"        f.cx += (tcx - f.cx) * s; f.cy += (tcy - f.cy) * s;\n"
"        f.sc += (tsc - f.sc) * s;\n"
"      }\n"
"      return fit[key];\n"
"    }\n"
"    function boundsOf(groups, extra) {\n"
"      var mnx = 1e9, mny = 1e9, mxx = -1e9, mxy = -1e9, any = false;\n"
"      function eat(x, y) { any = true; if (x < mnx) mnx = x; if (x > mxx) mxx = x; if (y < mny) mny = y; if (y > mxy) mxy = y; }\n"
"      (groups || []).forEach(function (pts) {\n"
"        if (!pts) return;\n"
"        var st = Math.max(1, Math.floor(pts.length / 800));\n"
"        for (var i = 0; i < pts.length; i += st) eat(pts[i][0], pts[i][1]);\n"
"      });\n"
"      (extra || []).forEach(function (p) { if (p) eat(p[0], p[1]); });\n"
"      return any ? [mnx, mny, mxx, mxy] : [-1, -1, 1, 1];\n"
"    }\n"
"    function prep(id) {\n"
"      if (!id) return null;\n"
"      var c = el(id); if (!c) return null;\n"
"      // canvas 像素严格按容器实际尺寸×DPR 设置，禁止固定宽高被 CSS 拉伸变形\n"
"      var W = c.clientWidth || 600, H = c.clientHeight || 400;\n"
"      var dpr = Math.min(cfg.dprCap, (typeof window !== 'undefined' && window.devicePixelRatio) || 1);\n"
"      var pw = Math.round(W * dpr), ph = Math.round(H * dpr);\n"
"      if (c.width !== pw) c.width = pw;\n"
"      if (c.height !== ph) c.height = ph;\n"
"      var x = c.getContext('2d');\n"
"      if (x.setTransform) x.setTransform(dpr, 0, 0, dpr, 0, 0);\n"
"      x.fillStyle = cfg.bg; x.fillRect(0, 0, W, H);\n"
"      x.globalAlpha = 1;\n"
"      return { c: c, x: x, W: W, H: H };\n"
"    }\n"
"    // IMU 立方体+重力小球（与预览页 drawGyro 同款），画在画布右下角\n"
"    function drawGyro(x, W, H, yawDeg, pitch, roll) {\n"
"      var yaw = (yawDeg || 0) * Math.PI / 180, cx = W - 54, cy = H - 54, r = 30;\n"
"      x.save();\n"
"      x.fillStyle = 'rgba(13,20,36,.88)'; x.beginPath(); x.arc(cx, cy, r + 14, 0, 7); x.fill();\n"
"      x.strokeStyle = '#2a3a5f'; x.lineWidth = 1; x.stroke();\n"
"      var V = [], i, j, l;\n"
"      for (i = -1; i <= 1; i += 2) for (j = -1; j <= 1; j += 2) for (l = -1; l <= 1; l += 2) V.push([i, j, l]);\n"
"      var cyaw = Math.cos(yaw), syaw = Math.sin(yaw);\n"
"      var tilt = 0.65 + (pitch || 0) * 0.005, ct = Math.cos(tilt), st = Math.sin(tilt);\n"
"      var P = V.map(function (v) {\n"
"        var x1 = v[0] * cyaw - v[1] * syaw, y1 = v[0] * syaw + v[1] * cyaw;\n"
"        var y2 = y1 * ct - v[2] * st, z2 = y1 * st + v[2] * ct;\n"
"        return [cx + x1 * r * 0.62, cy - z2 * r * 0.62 + y2 * r * 0.18];\n"
"      });\n"
"      var E = [[0,1],[0,2],[0,4],[1,3],[1,5],[2,3],[2,6],[3,7],[4,5],[4,6],[5,7],[6,7]];\n"
"      var cols = ['#58a6ff', '#2ea043', '#e3b341'];\n"
"      E.forEach(function (e, ei) {\n"
"        x.strokeStyle = cols[ei % 3]; x.lineWidth = 1.6;\n"
"        x.beginPath(); x.moveTo(P[e[0]][0], P[e[0]][1]); x.lineTo(P[e[1]][0], P[e[1]][1]); x.stroke();\n"
"      });\n"
"      var bx = cx + Math.sin(yaw + (roll || 0) * 0.01) * r * 0.5, by = cy - r * 0.72;\n"
"      if (x.createRadialGradient) {\n"
"        var g = x.createRadialGradient(bx - 3, by - 3, 1, bx, by, 9);\n"
"        g.addColorStop(0, '#fff'); g.addColorStop(1, '#58a6ff'); x.fillStyle = g;\n"
"      } else x.fillStyle = '#58a6ff';\n"
"      x.beginPath(); x.arc(bx, by, 7, 0, 7); x.fill();\n"
"      x.fillStyle = '#8d9cbd'; x.font = '10px sans-serif';\n"
"      x.fillText(cfg.imuLabel, cx - 10, cy + r + 20);\n"
"      x.restore();\n"
"    }\n"
"    function strideFor(total, cap) { return Math.max(cfg.drawStride, Math.ceil(total / (cap || cfg.maxDrawPts))); }\n"
"\n"
"    function draw2(key, id, frames, color, st, isVer) {\n"
"      var p = prep(id); if (!p) return;\n"
"      var x = p.x, W = p.W, H = p.H;\n"
"      var extra = isVer ? (st.traj || []).concat([[st.pose.x, st.pose.y]]) : [[0, 0]];\n"
"      if (isVer && st.walls) st.walls.forEach(function (w) { extra.push(w.start, w.end); });\n"
"      var groups = (frames || []).slice();\n"
"      if (isVer && st.occ && st.occ.length) groups.push(st.occ);\n"
"      var f = fitTo(key, W, H, boundsOf(groups, extra), zoom2);\n"
"      function SX(wx) { return W / 2 + (wx - f.cx) * f.sc; }\n"
"      function SY(wy) { return H / 2 - (wy - f.cy) * f.sc; }\n"
"      // 1m 网格（随 bounds，不写死范围）\n"
"      x.strokeStyle = cfg.grid; x.lineWidth = 1;\n"
"      var gx0 = Math.floor(f.cx - W / 2 / f.sc), gx1 = Math.ceil(f.cx + W / 2 / f.sc);\n"
"      var gy0 = Math.floor(f.cy - H / 2 / f.sc), gy1 = Math.ceil(f.cy + H / 2 / f.sc);\n"
"      x.beginPath();\n"
"      for (var g = gx0; g <= gx1; g++) { x.moveTo(SX(g), 0); x.lineTo(SX(g), H); }\n"
"      for (g = gy0; g <= gy1; g++) { x.moveTo(0, SY(g)); x.lineTo(W, SY(g)); }\n"
"      x.stroke();\n"
"      if (isVer && st.occ && st.occ.length) {\n"
"        x.fillStyle = cfg.occColor;\n"
"        var oStride = strideFor(st.occ.length, cfg.maxOccPts);\n"
"        for (var i = 0; i < st.occ.length; i += oStride) x.fillRect(SX(st.occ[i][0]) - 1, SY(st.occ[i][1]) - 1, 3, 3);\n"
"      }\n"
"      // 2D 叠加:地图完整性靠 occ 栅格,逐帧点只画最近帧(当前扫描),不全量重复画\n"
"      var drawFrames = frames || [];\n"
"      if (isVer && st.occ && st.occ.length > 50 && drawFrames.length > cfg.recentFrames2D)\n"
"        drawFrames = drawFrames.slice(-cfg.recentFrames2D);\n"
"      var total = 0; drawFrames.forEach(function (fr) { total += fr.length; });\n"
"      var stride = strideFor(total);\n"
"      x.fillStyle = color;\n"
"      drawFrames.forEach(function (fr) {\n"
"        for (var j = 0; j < fr.length; j += stride) x.fillRect(SX(fr[j][0]), SY(fr[j][1]), 1.6, 1.6);\n"
"      });\n"
"      if (isVer && opt.trajOn && st.traj && st.traj.length > 1) {\n"
"        x.strokeStyle = cfg.trajColor; x.lineWidth = 1.8; x.beginPath();\n"
"        st.traj.forEach(function (t, ti) { if (ti) x.lineTo(SX(t[0]), SY(t[1])); else x.moveTo(SX(t[0]), SY(t[1])); });\n"
"        x.stroke(); x.lineWidth = 1;\n"
"      }\n"
"      if (isVer && st.walls && st.walls.length) {\n"
"        x.strokeStyle = cfg.wallColor; x.lineWidth = 3; x.beginPath();\n"
"        st.walls.forEach(function (w) { x.moveTo(SX(w.start[0]), SY(w.start[1])); x.lineTo(SX(w.end[0]), SY(w.end[1])); });\n"
"        x.stroke(); x.lineWidth = 1;\n"
"        if (opt.wallLabelOn) drawWallLabels(x, W, H, SX, SY, st.walls);\n"
"      }\n"
"      var ox = isVer ? st.pose.x : 0, oy = isVer ? st.pose.y : 0;\n"
"      x.fillStyle = '#f44'; x.beginPath(); x.arc(SX(ox), SY(oy), 5, 0, 7); x.fill();\n"
"      if (isVer) { // 朝向线\n"
"        x.strokeStyle = cfg.sweepColor; x.lineWidth = 2; x.beginPath();\n"
"        x.moveTo(SX(ox), SY(oy));\n"
"        x.lineTo(SX(ox + Math.sin(st.pose.yaw) * 0.6), SY(oy + Math.cos(st.pose.yaw) * 0.6));\n"
"        x.stroke(); x.lineWidth = 1;\n"
"      }\n"
"      drawGyro(x, W, H, st.pose.yaw * 180 / Math.PI, st.pose.pitch, st.pose.roll);\n"
"    }\n"
"    // 墙标签：只标长墙、底色 pill、沿法向错开、重叠时下移避让\n"
"    function drawWallLabels(x, W, H, SX, SY, walls) {\n"
"      var list = walls.filter(function (w) { return (w.length_m || 0) >= cfg.minWallLabelLen; })\n"
"        .sort(function (a, b) { return b.length_m - a.length_m; })\n"
"        .slice(0, cfg.maxWallLabels);\n"
"      x.font = 'bold 11px sans-serif';\n"
"      var placed = [];\n"
"      list.forEach(function (w, i) {\n"
"        var mx = (w.start[0] + w.end[0]) / 2, my = (w.start[1] + w.end[1]) / 2;\n"
"        var dx = w.end[0] - w.start[0], dy = w.end[1] - w.start[1], L = Math.hypot(dx, dy) || 1;\n"
"        var side = i % 2 ? 1 : -1; // 相邻标签分居墙两侧\n"
"        var px = SX(mx) + (-dy / L) * side * 12, py = SY(my) - (dx / L) * side * 12;\n"
"        var txt = (w.id || '') + ' ' + (w.length_m || 0).toFixed(2) + 'm';\n"
"        var tw = (x.measureText ? x.measureText(txt).width : txt.length * 7) + 10, th = 16;\n"
"        var bx = Math.max(2, Math.min(W - tw - 2, px - tw / 2));\n"
"        var by = Math.max(2, Math.min(H - th - 2, py - th / 2));\n"
"        for (var t = 0; t < 8; t++) {\n"
"          var hit = placed.some(function (r) { return bx < r[0] + r[2] && bx + tw > r[0] && by < r[1] + r[3] && by + th > r[1]; });\n"
"          if (!hit) break;\n"
"          by += th + 2; if (by > H - th - 2) { by = 2; bx = Math.min(W - tw - 2, bx + tw / 2); }\n"
"        }\n"
"        placed.push([bx, by, tw, th]);\n"
"        x.fillStyle = 'rgba(46,16,101,.88)';\n"
"        if (x.roundRect) { x.beginPath(); x.roundRect(bx, by, tw, th, 8); x.fill(); }\n"
"        else x.fillRect(bx, by, tw, th);\n"
"        x.strokeStyle = cfg.wallColor; x.lineWidth = 1; x.strokeRect(bx, by, tw, th);\n"
"        x.fillStyle = '#e9d5ff'; x.fillText(txt, bx + 5, by + 12);\n"
"      });\n"
"    }\n"
"\n"
"    // 3D 投影与预览 a1-3d 同口径：rot.a=0 时 +X 右、+Y 正上(与2D一致不镜像)，-Y*sin(e) 为俯视\n"
"    // 三角函数每 draw3 只算一次(缓存进闭包),禁止每点重算 cos/sin\n"
"    function projFactory() {\n"
"      var ca = Math.cos(rot.a), sa = Math.sin(rot.a), ce = Math.cos(rot.e), se = Math.sin(rot.e);\n"
"      return function (p, out) {\n"
"        var X = p[0] * ca - p[1] * sa, Y = p[0] * sa + p[1] * ca;\n"
"        out[0] = X; out[1] = Y * se + ((p[2] == null ? cfg.sensorZ : p[2])) * ce;\n"
"        return out;\n"
"      };\n"
"    }\n"
"    function draw3(key, id, frames, st, isVer) {\n"
"      var p = prep(id); if (!p) return;\n"
"      var x = p.x, W = p.W, H = p.H;\n"
"      frames = frames || [];\n"
"      var origin = isVer ? [st.pose.x, st.pose.y, cfg.sensorZ] : [0, 0, cfg.sensorZ];\n"
"      var projU = projFactory(), tmp = [0, 0];\n"
"      // 分组：叠加开=全累积(抽稀到 maxDrawPts)；关=最近 overlayFrames 帧按帧龄淡出\n"
"      var start = opt.overlayOn ? 0 : Math.max(0, frames.length - Math.max(1, opt.overlayFrames));\n"
"      var shown = frames.slice(start);\n"
"      // bounds 单遍采样计算,不构建全量 projGroups\n"
"      var mnx = 1e9, mny = 1e9, mxx = -1e9, mxy = -1e9;\n"
"      function eatU(pt) { projU(pt, tmp);\n"
"        if (tmp[0] < mnx) mnx = tmp[0]; if (tmp[0] > mxx) mxx = tmp[0];\n"
"        if (tmp[1] < mny) mny = tmp[1]; if (tmp[1] > mxy) mxy = tmp[1]; }\n"
"      var total = 0;\n"
"      shown.forEach(function (fr) {\n"
"        total += fr.length;\n"
"        var stp = Math.max(1, Math.floor(fr.length / 200));\n"
"        for (var i = 0; i < fr.length; i += stp) eatU(fr[i]);\n"
"      });\n"
"      eatU(origin);\n"
"      if (isVer && st.traj) { var tst = Math.max(1, Math.floor(st.traj.length / 200));\n"
"        for (var ti = 0; ti < st.traj.length; ti += tst) eatU([st.traj[ti][0], st.traj[ti][1], cfg.sensorZ]); }\n"
"      var b = mnx > mxx ? [-1, -1, 1, 1] : [mnx, mny, mxx, mxy];\n"
"      var f = fitTo(key, W, H, b, z3);\n"
"      var q = [0, 0];\n"
"      function P(pt) { projU(pt, q); return [W / 2 + (q[0] - f.cx) * f.sc, H / 2 - (q[1] - f.cy) * f.sc]; }\n"
"      // 地面网格按当前 bounds 铺\n"
"      x.strokeStyle = cfg.grid; x.lineWidth = 1;\n"
"      var g0 = Math.floor(Math.min(b[0], b[1]) - 1), g1 = Math.ceil(Math.max(b[2], b[3]) + 1);\n"
"      if (g1 - g0 > 40) { g0 = -20; g1 = 20; }\n"
"      x.beginPath();\n"
"      for (var g = g0; g <= g1; g++) {\n"
"        var a1 = P([g, g0, 0]), a2 = P([g, g1, 0]), a3 = P([g0, g, 0]), a4 = P([g1, g, 0]);\n"
"        x.moveTo(a1[0], a1[1]); x.lineTo(a2[0], a2[1]); x.moveTo(a3[0], a3[1]); x.lineTo(a4[0], a4[1]);\n"
"      }\n"
"      x.stroke();\n"
"      var stride = strideFor(total);\n"
"      var lastColor = null;\n"
"      shown.forEach(function (fr, gi) {\n"
"        var age = shown.length <= 1 ? 1 : gi / (shown.length - 1);\n"
"        var isCur = gi === shown.length - 1 && shown.length > 1;\n"
"        x.globalAlpha = opt.overlayOn ? 1 : cfg.minAlpha + (1 - cfg.minAlpha) * Math.pow(age, 1.4);\n"
"        var sz = opt.overlayOn ? 1.6 : 1.1 + age * 1.3;\n"
"        var s2 = (opt.sweepOn && isCur) ? 2.6 : sz;\n"
"        for (var j = 0; j < fr.length; j += stride) {\n"
"          var pt = fr[j], z = pt[2] == null ? cfg.sensorZ : pt[2];\n"
"          var col = (opt.sweepOn && isCur) ? cfg.sweepColor\n"
"            : z < 0.6 ? '#888' : z < 1.4 ? '#58a6ff' : z < 2.1 ? '#2ea043' : '#f85149';\n"
"          if (col !== lastColor) { x.fillStyle = col; lastColor = col; } // 色带不变不改 fillStyle\n"
"          projU(pt, q);\n"
"          x.fillRect(W / 2 + (q[0] - f.cx) * f.sc, H / 2 - (q[1] - f.cy) * f.sc, s2, s2);\n"
"        }\n"
"      });\n"
"      x.globalAlpha = 1;\n"
"      if (isVer && opt.trajOn && st.traj && st.traj.length > 1) {\n"
"        x.strokeStyle = cfg.trajColor; x.lineWidth = 1.8; x.beginPath();\n"
"        var tStep = Math.max(1, Math.floor(st.traj.length / 1000));\n"
"        for (var tj = 0; tj < st.traj.length; tj += tStep) {\n"
"          var tq = P([st.traj[tj][0], st.traj[tj][1], cfg.sensorZ]);\n"
"          if (tj) x.lineTo(tq[0], tq[1]); else x.moveTo(tq[0], tq[1]);\n"
"        }\n"
"        x.stroke(); x.lineWidth = 1;\n"
"      }\n"
"      // 扫掠：光束端点=最新帧最新生成点（同源同坐标），带尾迹\n"
"      var sweepTxt = '';\n"
"      var cur = frames.length ? frames[frames.length - 1] : null;\n"
"      if (opt.sweepOn && cur && cur.length) {\n"
"        var k = cur.length - 1, endPt = cur[k], qo = P(origin), qe = P(endPt);\n"
"        x.fillStyle = cfg.sweepColor;\n"
"        for (var j2 = 0; j2 <= k; j2++) { var qc = P(cur[j2]); x.fillRect(qc[0] - 1, qc[1] - 1, 2.4, 2.4); }\n"
"        for (var j3 = Math.max(0, k - cfg.sweepTrail); j3 < k; j3++) {\n"
"          var q2 = P(cur[j3]);\n"
"          var al = 0.04 + 0.16 * (j3 - Math.max(0, k - cfg.sweepTrail) + 1) / cfg.sweepTrail;\n"
"          x.strokeStyle = 'rgba(0,229,255,' + al.toFixed(3) + ')'; x.lineWidth = 1;\n"
"          x.beginPath(); x.moveTo(qo[0], qo[1]); x.lineTo(q2[0], q2[1]); x.stroke();\n"
"        }\n"
"        x.strokeStyle = cfg.sweepColor; x.lineWidth = 2.5;\n"
"        x.beginPath(); x.moveTo(qo[0], qo[1]); x.lineTo(qe[0], qe[1]); x.stroke(); x.lineWidth = 1;\n"
"        x.fillStyle = '#fff'; x.beginPath(); x.arc(qe[0], qe[1], 4, 0, 7); x.fill();\n"
"        x.strokeStyle = cfg.sweepColor; x.beginPath(); x.arc(qe[0], qe[1], 6.5, 0, 7); x.stroke();\n"
"        x.fillStyle = '#f44'; x.beginPath(); x.arc(qo[0], qo[1], 5, 0, 7); x.fill();\n"
"        var deg = ((Math.atan2(endPt[0] - origin[0], endPt[1] - origin[1]) * 57.3) % 360 + 360) % 360;\n"
"        var dist = Math.hypot(endPt[0] - origin[0], endPt[1] - origin[1],\n"
"          (endPt[2] == null ? cfg.sensorZ : endPt[2]) - origin[2]);\n"
"        sweepTxt = ' · 扫掠 ' + deg.toFixed(0) + '° 点' + (k + 1) + '/' + cur.length + ' 距' + dist.toFixed(2) + 'm';\n"
"      }\n"
"      // 右上 2D上 罗盘\n"
"      (function () {\n"
"        var dx = -Math.sin(rot.a), dy = -Math.cos(rot.a) * Math.sin(rot.e);\n"
"        var dl = Math.hypot(dx, dy) || 1, ang = Math.atan2(dy, dx);\n"
"        var cx = W - 46, cy = 46, cl = 26, ex = cx + dx / dl * cl, ey = cy + dy / dl * cl;\n"
"        x.save();\n"
"        x.fillStyle = 'rgba(13,20,36,.88)'; x.beginPath(); x.arc(cx, cy, 36, 0, 7); x.fill();\n"
"        x.strokeStyle = '#2a3a5f'; x.lineWidth = 1; x.stroke();\n"
"        x.strokeStyle = cfg.northColor; x.fillStyle = cfg.northColor; x.lineWidth = 3;\n"
"        x.beginPath(); x.moveTo(cx - dx / dl * 10, cy - dy / dl * 10); x.lineTo(ex, ey); x.stroke();\n"
"        x.beginPath(); x.moveTo(ex + dx / dl * 7, ey + dy / dl * 7);\n"
"        x.lineTo(ex - 9 * Math.cos(ang - 0.45), ey - 9 * Math.sin(ang - 0.45));\n"
"        x.lineTo(ex - 9 * Math.cos(ang + 0.45), ey - 9 * Math.sin(ang + 0.45));\n"
"        x.closePath(); x.fill();\n"
"        x.font = 'bold 11px sans-serif'; x.fillText(cfg.northLabel, cx - 13, cy + 34);\n"
"        x.restore();\n"
"      })();\n"
"      x.fillStyle = '#9fb0c3'; x.font = '12px sans-serif';\n"
"      var shownN = opt.overlayOn ? 0 : Math.min(Math.max(1, opt.overlayFrames), frames.length);\n"
"      x.fillText('3D ' + (opt.overlayOn ? '叠加全累积·抽稀' : '最近' + shownN + '帧·旧淡新明') + sweepTxt +\n"
"        ((isVer && opt.trajOn && st.traj) ? ' · 轨迹开' : ''), 8, 16);\n"
"      drawGyro(x, W, H, st.pose.yaw * 180 / Math.PI, st.pose.pitch, st.pose.roll);\n"
"    }\n"
"\n"
"    function draw(st) {\n"
"      st = st || {};\n"
"      st.pose = st.pose || { x: 0, y: 0, yaw: 0, pitch: 0, roll: 0 };\n"
"      if (cfg.ids.raw2) draw2('raw2', cfg.ids.raw2, st.rawFrames, cfg.rawColor, st, false);\n"
"      if (cfg.ids.raw3) draw3('raw3', cfg.ids.raw3, st.rawFrames, st, false);\n"
"      draw2('ver2', cfg.ids.ver2, st.verFrames, cfg.verColor, st, true);\n"
"      draw3('ver3', cfg.ids.ver3, st.verFrames, st, true);\n"
"    }\n"
"    // 交互：3D 拖动旋转(pointer capture 防丢)、2D/3D 滚轮缩放；onChange 回调重绘\n"
"    function bind(onChange) {\n"
"      [cfg.ids.raw2, cfg.ids.ver2].filter(Boolean).forEach(function (id) {\n"
"        var c = el(id); if (!c || !c.addEventListener) return;\n"
"        c.addEventListener('wheel', function (e) {\n"
"          e.preventDefault();\n"
"          zoom2 = Math.min(8, Math.max(0.3, zoom2 * Math.exp(-e.deltaY * 0.0012)));\n"
"          if (onChange) onChange();\n"
"        }, { passive: false });\n"
"      });\n"
"      [cfg.ids.raw3, cfg.ids.ver3].filter(Boolean).forEach(function (id) {\n"
"        var c = el(id); if (!c || !c.addEventListener) return;\n"
"        var drag = null;\n"
"        c.addEventListener('wheel', function (e) {\n"
"          e.preventDefault();\n"
"          z3 = Math.min(8, Math.max(0.3, z3 * Math.exp(-e.deltaY * 0.0012)));\n"
"          if (onChange) onChange();\n"
"        }, { passive: false });\n"
"        c.addEventListener('pointerdown', function (e) {\n"
"          drag = { x: e.clientX, y: e.clientY };\n"
"          if (c.setPointerCapture) try { c.setPointerCapture(e.pointerId); } catch (err) {}\n"
"        });\n"
"        c.addEventListener('pointermove', function (e) {\n"
"          if (!drag) return;\n"
"          rot.a += (e.clientX - drag.x) * 0.01;\n"
"          rot.e += (e.clientY - drag.y) * 0.01;\n"
"          clampRot();\n"
"          drag = { x: e.clientX, y: e.clientY };\n"
"          if (onChange) onChange();\n"
"        });\n"
"        ['pointerup', 'pointercancel'].forEach(function (ev) {\n"
"          c.addEventListener(ev, function () { drag = null; });\n"
"        });\n"
"      });\n"
"    }\n"
"    return { cfg: cfg, reset: reset, setOptions: setOptions, resetView: resetView, draw: draw, bind: bind,\n"
"             state: function () { return { rot: rot, zoom2: zoom2, z3: z3, opt: opt, fit: fit }; } };\n"
"  }\n"
"  root.createA1View = createA1View;\n"
"  if (typeof module !== 'undefined' && module.exports) module.exports = { createA1View: createA1View };\n"
"})(typeof window !== 'undefined' ? window : globalThis);\n"
"\n"
"var data=[],a1frames=[],a1total=0,recording=false,ws,lastImu=null;\n"
"// 录制状态机(网页侧)：ESP status 为唯一权威，toggle 只认 status/ack；boot_id 变化=ESP重启\n"
"var espBoot=0,espSession=0,mySession=0,pendingCmd='',pendingTimer=0,segments=[];\n"
"function setPending(cmd){pendingCmd=cmd;var b=document.getElementById('toggle');b.disabled=!!cmd;b.textContent=cmd?'同步中…':(recording?'停止录制':'开始录制');clearTimeout(pendingTimer);if(cmd)pendingTimer=setTimeout(function(){log('WARN '+cmd+' 等 ack 超时，以 ESP status 为准');setPending('')},6000)}\n"
"var v6=createV6Live({});\n"
"var view=createA1View({ids:{ver2:'ver2',ver3:'ver3'}}); // 只搬预览页 V6 版本列：左2D右3D\n"
"function log(t){var L=document.getElementById('log');if(L)L.textContent=(t+'\\n'+L.textContent).slice(0,4000)}\n"
"function overlayFrames(){var s=document.getElementById('overlaySel').value;var n=s==='custom'?Number(document.getElementById('customFrames').value):Number(s);return Math.min(999,Math.max(1,Math.round(n)||1))}\n"
"function applyToggles(){var ov=document.getElementById('overlayOn').checked;document.getElementById('overlayBox').style.display=ov?'none':'';document.getElementById('customFrames').style.display=document.getElementById('overlaySel').value==='custom'?'':'none';view.setOptions({sweepOn:document.getElementById('sweepOn').checked,trajOn:document.getElementById('trajOn').checked,overlayOn:ov,overlayFrames:overlayFrames(),wallLabelOn:document.getElementById('wallLabelOn').checked})}\n"
"['sweepOn','trajOn','overlayOn','wallLabelOn'].forEach(function(id){document.getElementById(id).onchange=function(){applyToggles();drawAll(true)}});\n"
"document.getElementById('overlaySel').onchange=function(){applyToggles();drawAll(true)};\n"
"document.getElementById('customFrames').oninput=function(){applyToggles();drawAll(true)};\n"
"document.getElementById('resetView').onclick=function(){view.resetView();drawAll(true)};\n"
"var drawQueued=false,lastDrawAt=0,drawTimer=0;\n"
"// 绘制节流:录制中最多10fps重画(点阵大时60fps必卡);交互(开关/拖动/缩放)传true立即画\n"
"function drawAll(now){if(now){clearTimeout(drawTimer);drawQueued=false;lastDrawAt=Date.now();doDraw();return}var wait=100-(Date.now()-lastDrawAt);if(wait<=0){lastDrawAt=Date.now();doDraw()}else if(!drawQueued){drawQueued=true;drawTimer=setTimeout(function(){drawQueued=false;lastDrawAt=Date.now();doDraw()},wait)}}\n"
"function doDraw(){var S=v6.state();view.draw({verFrames:S.framePts,occ:v6occ,walls:S.walls,traj:S.traj,pose:{x:S.x,y:S.y,yaw:S.yawDisp,pitch:S.pitch,roll:S.roll}})}\n"
"view.bind(function(){drawAll(true)});applyToggles();\n"
"var v6occ=[],v6occAt=0;\n"
"function v6reset(){v6.reset();v6occ=[];v6occAt=0;lastImu=null;view.reset();syncPanel()}\n"
"function syncPanel(){var S=v6.state();\n"
"document.getElementById('v6stat').textContent='V6实时: 帧 '+S.used+'/'+S.framesSeen+' 内点 '+(S.lastInl*100).toFixed(0)+'% 残差 '+(S.lastMed*100).toFixed(1)+'cm 墙 '+S.walls.length+' 倾斜 '+S.tiltDeg.toFixed(0)+'° bias '+S.bias.map(function(b){return b.toFixed(2)}).join('/')+' 跳过倾斜'+S.skipped.tilt+'/ICP'+S.skipped.icp+' 处理 '+S.procMs.toFixed(1)+'ms/帧';\n"
"document.getElementById('cntInfo').textContent='已收 IMU '+data.length+' 条 · A1 '+a1total+' 帧';\n"
"document.getElementById('poseInfo').textContent='位姿 x '+S.x.toFixed(2)+' · y '+S.y.toFixed(2)+' · yaw '+((S.yawDisp*180/Math.PI%360+360)%360).toFixed(1)+'°';\n"
"var g=lastImu&&lastImu.gyro,a=lastImu&&lastImu.acc;\n"
"document.getElementById('imuInfo').innerHTML='IMU pitch '+S.pitch.toFixed(1)+'° · roll '+S.roll.toFixed(1)+'°<br>gyro '+(g?g.map(function(v){return (+v).toFixed(1)}).join('/'):'无')+' °/s<br>acc '+(a?a.map(function(v){return (+v).toFixed(2)}).join('/'):'无')+' m/s²';\n"
"document.getElementById('wallInfo').textContent='墙段 '+S.walls.length+(S.walls.length?'：'+S.walls.map(function(w){return w.id+' '+w.length_m.toFixed(2)+'m'}).join(' · '):'');\n"
"if(Date.now()-v6occAt>1000){v6occAt=Date.now();v6occ=v6.occupiedPts()}}\n"
"var lastSyncAt=0;function syncPanelThrottled(){var now=Date.now();if(now-lastSyncAt>=250){lastSyncAt=now;syncPanel()}}\n"
"function onImu(m){var d=m.data||[];if(d.length)lastImu=d[d.length-1];v6.feedImu(d);var a=m.a1||[];for(var j=0;j<a.length;j++)v6.feedFrame(a[j]);syncPanelThrottled();drawAll()}\n"
"function onStatus(m){\n"
"var bootChanged=espBoot&&m.boot_id&&m.boot_id!==espBoot;\n"
"var wasRecording=recording;\n"
"espBoot=m.boot_id||espBoot;espSession=m.session||espSession;recording=!!m.recording;\n"
"if(recording!==wasRecording)latReset(); // start/stop 状态翻转即复位延迟统计\n"
"if(pendingCmd&&((pendingCmd==='start'&&recording)||(pendingCmd==='stop'&&!recording)))setPending('');\n"
"else if(!pendingCmd)setPending('');\n"
"if(bootChanged){\n"
"log('检测到ESP重启 boot '+m.boot_id+(wasRecording?'，此前在录制':''));\n"
"segments.push({boot_id:m.boot_id,at:new Date().toISOString(),imu:data.length,a1:a1frames.length,note:'ESP重启断点，旧数据保留导出'});\n"
"v6reset(); // V6/帧计数按新 session 重算，不与旧数据混算；data/a1frames 保留\n"
"if(wasRecording&&!recording){\n"
"log('检测到ESP重启，自动恢复录制 session='+mySession);\n"
"setPending('start');\n"
"ws.send(JSON.stringify({cmd:'start',sessionId:mySession}));\n"
"}\n"
"}\n"
"}\n"
"function conn(){ws=new WebSocket('ws://'+location.host+'/ws');ws.onclose=function(){document.getElementById('st').textContent='ESP32断开，重连中';setTimeout(conn,2000)};ws.onerror=function(){try{ws.close()}catch(e){}};ws.onopen=function(){ws.send(JSON.stringify({role:'web'}));log('web ws open')};ws.onmessage=function(e){var m;try{m=JSON.parse(e.data)}catch(x){log('bad json');return}if(m.type==='ack'){log('ack '+m.cmd+' recording='+m.recording+' session='+m.session+' boot='+m.boot_id);recording=!!m.recording;espSession=m.session||espSession;if(pendingCmd===m.cmd)setPending('');else setPending('');return}if(m.type==='status'){onStatus(m);document.getElementById('st').textContent=(m.phone?'手机已接通':'手机未接通')+' ESP scan='+m.scan+' motor='+m.motor+' vcp='+m.vcp+' USB收字节='+m.rx+' 节点='+m.nodes+' 上次USB='+(m.rxAge<0?'无':m.rxAge+'ms前')+' scan命令err='+m.txerr+' 已发手机帧='+m.sent+' 发手机失败='+m.perr;statusDiag(m);return}if(m.type==='calibrate'){showCalib();return}if(m.type==='log'){log(m.msg);return}if(m.type==='imu'){latTick(m);data=data.concat(m.data||[]);a1total+=(m.a1?m.a1.length:0);if(m.a1)a1frames=a1frames.concat(m.a1);onImu(m)}}}\n"
"conn();\n"
"var calibTimer=0,lastCalib=0,audioCtx=null;\n"
"function beep(f,d,delay){try{if(!audioCtx)audioCtx=new (window.AudioContext||window.webkitAudioContext)();if(audioCtx.state==='suspended')audioCtx.resume();var t0=audioCtx.currentTime+(delay||0);var o=audioCtx.createOscillator(),g=audioCtx.createGain();o.type='sine';o.frequency.value=f;g.gain.setValueAtTime(0.25,t0);g.gain.exponentialRampToValueAtTime(0.001,t0+d);o.connect(g);g.connect(audioCtx.destination);o.start(t0);o.stop(t0+d+0.02)}catch(e){log('beep fail '+e)}}\n"
"function showCalib(done){var now=Date.now();if(now-lastCalib<4000){if(done)done();return}lastCalib=now;var c=document.getElementById('calib');c.style.display='block';c.textContent='校准中：手机+A1 静止放好，请勿移动… 2';beep(880,0.18,0);clearTimeout(calibTimer);calibTimer=setTimeout(function(){c.textContent='校准中… 1';beep(880,0.18,0);calibTimer=setTimeout(function(){c.textContent='校准完成 ✅ 开始录制，可以拿起采集了';beep(1320,0.22,0);beep(1320,0.3,0.28);log('calibration done, beep, start recording');if(done)done();calibTimer=setTimeout(function(){c.style.display='none'},3000)},1000)},1000)}\n"
"var lastScanSeen=-1,lastScanAt=0,lastDiagLog=0;\n"
"function statusDiag(m){var now=Date.now();if(m.scan!==lastScanSeen){if(lastScanSeen>=0)log('ESP scan '+lastScanSeen+' -> '+m.scan+' rx='+m.rx+' nodes='+m.nodes+' sent='+m.sent);lastScanSeen=m.scan;lastScanAt=now}if(m.recording&&now-lastScanAt>3000&&now-lastDiagLog>5000){lastDiagLog=now;log('WARN 录制中scan不涨 scan='+m.scan+' motor='+m.motor+' vcp='+m.vcp+' USB收字节='+m.rx+' 节点='+m.nodes+' 上次USB='+(m.rxAge<0?'无':m.rxAge+'ms前')+' scan命令err='+m.txerr+' 已发手机='+m.sent+' '+(m.rx===0?'=> A1没发数据:查供电/线/scan命令':(m.nodes===0?' => 有字节没解析:查波特率/模式':' => 有节点没帧起始/没发手机')))}}\n"
"var lastMsgAt=0,msgGap=0,lastFrameAt=0,frameGap=0,frameCnt=0,imuCnt=0,rateT=performance.now(),a1Fps=0,imuHz=0;\n"
"function latReset(){lastMsgAt=0;msgGap=0;lastFrameAt=0;frameGap=0;frameCnt=0;imuCnt=0;rateT=performance.now();a1Fps=0;imuHz=0}\n"
"function latTick(m){if(!recording)return;var now=performance.now();var mg=lastMsgAt?now-lastMsgAt:0;if(mg>0&&mg<1000)msgGap=msgGap?msgGap*0.8+mg*0.2:mg;lastMsgAt=now;var na=(m.a1||[]).length;if(na){var fg=lastFrameAt?(now-lastFrameAt)/na:0;if(fg>0&&fg<1000)frameGap=frameGap?frameGap*0.8+fg*0.2:fg;lastFrameAt=now;frameCnt+=na}imuCnt+=(m.data||[]).length;if(now-rateT>=1000){a1Fps=frameCnt*1000/(now-rateT);imuHz=imuCnt*1000/(now-rateT);frameCnt=0;imuCnt=0;rateT=now}}\n"
"setInterval(function(){var el=document.getElementById('lat');if(!recording){el.textContent='延迟: 已停止/等待数据';return}var now=performance.now();var age=lastFrameAt?Math.round(now-lastFrameAt):-1;if(age<0||age>2000){el.textContent='延迟: 等待数据(上一帧超2秒)';return}el.textContent='延迟: 上一A1帧 '+age+'ms前 · 帧间隔~'+Math.round(frameGap)+'ms · 消息间隔~'+Math.round(msgGap)+'ms · A1 '+a1Fps.toFixed(1)+'fps · IMU '+imuHz.toFixed(0)+'Hz'},100);\n"
"function loadEx(n){log('loading example '+n);fetch('/example?n='+n).then(function(r){return r.json()}).then(function(d){data=[];a1frames=[];a1total=0;v6reset();var imu=d.imu,a1=d.a1,ai=0;for(var i=0;i<imu.length;i+=20){var chunk=imu.slice(i,i+20);var frames=[];while(ai<a1.length&&a1[ai].phone_mono<=chunk[chunk.length-1].mono){frames.push(a1[ai]);ai++}data=data.concat(chunk);a1frames=a1frames.concat(frames);a1total+=frames.length;onImu({data:chunk,a1:frames})}v6.flush();v6occ=v6.occupiedPts();syncPanel();doDraw();log('example '+n+' done walls='+v6.state().walls.length)})}\n"
"document.getElementById('toggle').onclick=function(){if(pendingCmd){log('状态同步中，忽略重复点击');return}if(recording){beep(520,0.25,0);latReset();setPending('stop');ws.send(JSON.stringify({cmd:'stop',sessionId:mySession}));v6.flush();v6occ=v6.occupiedPts();syncPanel();doDraw();log('stop sent session='+mySession+', V6 walls='+v6.state().walls.length)}else{data=[];a1frames=[];a1total=0;segments=[];latReset();mySession=(Date.now()%2000000000)+1;v6reset();doDraw();log('calibrating 2s in browser with beep, then start session='+mySession);showCalib(function(){setPending('start');ws.send(JSON.stringify({cmd:'start',sessionId:mySession}));log('start sent after calibration session='+mySession)})}};\n"
"document.getElementById('exp').onclick=function(){var a=document.createElement('a');a.href=URL.createObjectURL(new Blob([JSON.stringify({imu:data,a1:a1frames,segments:segments,boot_id:espBoot,session:mySession})],{type:'application/json'}));a.download='imu.json';a.click()};\n"
"window.addEventListener('resize',function(){drawAll(true)});\n"
"doDraw();\n"
"</script></body></html>\n"
"\n";
static esp_err_t relay_send(int fd, const char *s) {
    if (fd < 0 || !g_http) return ESP_FAIL;
    httpd_ws_frame_t f = {};
    f.final = true; f.type = HTTPD_WS_TYPE_TEXT;
    f.payload = (uint8_t *)s; f.len = strlen(s);
    return httpd_ws_send_frame_async(g_http, fd, &f);
}
static void relay_send_web(const char *s) { for (int i=0;i<4;i++) if (g_web_fds[i]>=0) relay_send(g_web_fds[i], s); }
static void relay_status(void) {
    char buf[448];
    long long rx_age = g_last_rx_us ? (esp_timer_get_time() - g_last_rx_us) / 1000 : -1;
    snprintf(buf, sizeof(buf), "{\"type\":\"status\",\"boot_id\":%u,\"session\":%u,\"phone\":%s,\"scan\":%u,\"motor\":%s,\"vcp\":%s,\"recording\":%s,\"rx\":%u,\"nodes\":%u,\"rxAge\":%lld,\"txerr\":%d,\"sent\":%u,\"perr\":%d,\"retry\":%u,\"scanDrop\":%u,\"sbDrop\":%d,\"heap\":%u}",
             (unsigned)g_boot_id, (unsigned)g_session,
             g_phone_fd >= 0 ? "true" : "false", (unsigned)g_scan_events, g_motor_on?"true":"false", g_vcp?"true":"false", g_recording?"true":"false",
             (unsigned)g_rx_raw_bytes, (unsigned)g_nodes, rx_age, g_scan_cmd_err, (unsigned)g_scan_sent, g_phone_send_err, (unsigned)g_retry_count, (unsigned)g_scan_dropped, (int)g_rx_stream_drops, (unsigned)esp_get_free_heap_size());
    relay_send_web(buf);
}
static void relay_log_web(const char *msg) {
    char buf[256];
    snprintf(buf, sizeof(buf), "{\"type\":\"log\",\"msg\":\"%s\"}", msg);
    relay_send_web(buf);
}
static void relay_scan_tx_task(void *arg) { (void)arg; static char buf[4096]; scan_frame_t fr;
  while (1) { if (xQueueReceive(g_scan_queue, &fr, portMAX_DELAY) != pdTRUE) continue;
    if (g_phone_fd < 0) { g_phone_send_err++; continue; }
    int n = snprintf(buf, sizeof(buf), "{\"type\":\"a1\",\"seq\":%u,\"esp_ms\":%lld,\"data\":{\"ranges\":[", (unsigned)fr.seq, (long long)fr.esp_ms);
    for (int i = 0; i < 360 && n < (int)sizeof(buf) - 16; i++) {
      if (fr.mm[i] < 0) n += snprintf(buf+n, sizeof(buf)-n, "%snull", i?",":"");
      else n += snprintf(buf+n, sizeof(buf)-n, "%s%d.%02d", i?",":"", fr.mm[i]/1000, (fr.mm[i]%1000)/10);
    }
    snprintf(buf+n, sizeof(buf)-n, "]}}");
    if (relay_send(g_phone_fd, buf) == ESP_OK) g_scan_sent++; else g_phone_send_err++;
  } }
static void relay_enqueue_scan(void) {
  if (!g_scan_queue) return;
  static scan_frame_t fr;
  fr.seq = g_scan_events; fr.esp_ms = g_frame_start_ms ? g_frame_start_ms : esp_timer_get_time()/1000;
  memcpy(fr.mm, g_ranges_mm, sizeof(fr.mm));
  if (xQueueSend(g_scan_queue, &fr, 0) != pdTRUE) { scan_frame_t old; xQueueReceive(g_scan_queue,&old,0); g_scan_dropped++; xQueueSend(g_scan_queue,&fr,0); }
}
static void relay_node(const uint8_t *b) {
    g_nodes++;
    if (!g_ranges_init) { for (int i = 0; i < 360; i++) g_ranges_mm[i] = -1; g_ranges_init = true; g_frame_start_ms = esp_timer_get_time()/1000; }
    if (b[0] & 0x01) { relay_enqueue_scan(); for (int i = 0; i < 360; i++) g_ranges_mm[i] = -1; g_frame_start_ms = esp_timer_get_time()/1000; }
    int angle_q6 = (b[1] >> 1) | (b[2] << 7);
    int dist_mm = (b[3] | (b[4] << 8)) / 4;
    int idx = ((angle_q6 + 32) / 64) % 360;
    if (dist_mm > 0 && dist_mm < 32767) g_ranges_mm[idx] = (int16_t)dist_mm;
}
static void relay_motor_scan(bool on) {
    xSemaphoreTake(g_lock, portMAX_DELAY);
    if (g_vcp) {
        if (on) {
            // 电机先转稳再发 scan 命令：电机刚起转就收 A5 20 时 A1 偶发不起流(无数据问题)
            set_motor_locked(true);
            vTaskDelay(pdMS_TO_TICKS(700));
            const uint8_t scan_cmd[2] = {0xA5, 0x20};
            esp_err_t e = g_vcp->tx_blocking((uint8_t*)scan_cmd, 2, 1000);
            g_scan_cmd_err = (int)e;
            ESP_LOGI(TAG, "[A1] scan cmd A5 20 tx=%s motor=%d", esp_err_to_name(e), g_motor_on ? 1 : 0);
            a1_scan_parser_reset();
        } else {
            const uint8_t stop_cmd[2] = {0xA5, 0x25};
            esp_err_t e = g_vcp->tx_blocking((uint8_t*)stop_cmd, 2, 1000);
            g_scan_cmd_err = (int)e;
            ESP_LOGI(TAG, "[A1] stop cmd A5 25 tx=%s", esp_err_to_name(e));
            set_motor_locked(false);
        }
    } else {
        g_scan_cmd_err = -1;
        ESP_LOGW(TAG, "[A1] motor_scan(%d) but no VCP", on ? 1 : 0);
    }
    xSemaphoreGive(g_lock);
}
static esp_err_t relay_root(httpd_req_t *req) {
    httpd_resp_set_type(req, "text/html; charset=utf-8");
    return httpd_resp_send(req, RELAY_PAGE, HTTPD_RESP_USE_STRLEN);
}
static void relay_ack(int fd, const char *cmd) {
    char buf[192];
    snprintf(buf, sizeof(buf), "{\"type\":\"ack\",\"cmd\":\"%s\",\"boot_id\":%u,\"session\":%u,\"recording\":%s}",
             cmd, (unsigned)g_boot_id, (unsigned)g_session, g_recording ? "true" : "false");
    if (fd >= 0) relay_send(fd, buf);
    relay_send_web(buf);
}
// 幂等 start：已在录制同 session -> 不重置计数，自愈检查电机/scan 后回 ack+status；
// 新 session(或未录制) -> 完整 start 流程。换电重启后 g_recording=false，任何 start 都能真正启动。
static void relay_do_start(int fd, uint32_t session_req, const char *why) {
    if (g_recording && (session_req == 0 || session_req == g_session)) {
        int64_t now = esp_timer_get_time();
        int64_t last_rx = g_last_rx_us ? g_last_rx_us : g_rec_start_us;
        if (!g_motor_on || (last_rx && now - last_rx > 1200000)) {
            relay_log_web("ESP start duplicate: self-heal motor+scan");
            relay_motor_scan(true);
        } else {
            relay_log_web("ESP start duplicate (same session): ack only");
        }
        relay_ack(fd, "start"); relay_status();
        return;
    }
    g_recording = true;
    g_session = session_req ? session_req : (g_session + 1);
    g_scan_events = 0; g_rx_raw_bytes = 0; g_nodes = 0; g_scan_sent = 0; g_phone_send_err = 0;
    g_last_rx_us = 0; g_rec_start_us = esp_timer_get_time(); g_last_retry_us = 0; g_retry_count = 0;
    char m[160];
    snprintf(m, sizeof(m), "ESP start session=%u (%s): stop+calibrate+scan", (unsigned)g_session, why);
    relay_log_web(m);
    relay_motor_scan(false); vTaskDelay(pdMS_TO_TICKS(300));
    relay_send(g_phone_fd, "{\"cmd\":\"calibrate\"}");
    relay_send_web("{\"type\":\"calibrate\"}");
    relay_motor_scan(true);
    snprintf(m, sizeof(m), "ESP scan cmd sent txerr=%d motor=%d vcp=%d phone_fd=%d session=%u",
             g_scan_cmd_err, g_motor_on?1:0, g_vcp?1:0, g_phone_fd, (unsigned)g_session);
    relay_log_web(m);
    // 通知手机进入录制(带 session/boot_id，手机据此对齐状态；旧 APK 忽略未知字段)
    char pm[160];
    snprintf(pm, sizeof(pm), "{\"cmd\":\"start\",\"session\":%u,\"boot_id\":%u}",
             (unsigned)g_session, (unsigned)g_boot_id);
    relay_send(g_phone_fd, pm);
    relay_ack(fd, "start"); relay_status();
}
// 幂等 stop：未录制也回 ack+status 并确保电机停，不静默吞
static void relay_do_stop(int fd) {
    if (g_recording) {
        g_recording = false;
        relay_motor_scan(false);
        char pm[160];
        snprintf(pm, sizeof(pm), "{\"cmd\":\"stop\",\"session\":%u,\"boot_id\":%u}",
                 (unsigned)g_session, (unsigned)g_boot_id);
        relay_send(g_phone_fd, pm);
        relay_log_web("ESP stop: motor off");
    } else {
        if (g_motor_on) relay_motor_scan(false);
        relay_log_web("ESP stop duplicate (not recording): ack only");
    }
    relay_ack(fd, "stop"); relay_status();
}
static uint32_t relay_parse_session(const char *s) {
    const char *q = strstr(s, "\"sessionId\"");
    if (!q) q = strstr(s, "\"session\"");
    if (!q) return 0;
    q = strchr(q, ':');
    return q ? (uint32_t)strtoul(q + 1, NULL, 10) : 0;
}
static esp_err_t relay_ws(httpd_req_t *req) {
    if (req->method == HTTP_GET) { ESP_LOGI(TAG, "ws handshake fd=%d", httpd_req_to_sockfd(req)); return ESP_OK; }
    httpd_ws_frame_t f = {};
    f.type = HTTPD_WS_TYPE_TEXT;
    if (httpd_ws_recv_frame(req, &f, 0) != ESP_OK) return ESP_FAIL;
    if (!f.len || f.len > 65536) return ESP_OK;
    uint8_t *buf = (uint8_t *)calloc(1, f.len + 1);
    f.payload = buf;
    esp_err_t ret = httpd_ws_recv_frame(req, &f, f.len);
    if (ret != ESP_OK) { free(buf); return ret; }
    int fd = httpd_req_to_sockfd(req);
    char *s = (char *)buf;
    if (strstr(s, "\"role\":\"phone\"")) {
        g_phone_fd = fd;
        bool phone_rec = strstr(s, "\"recording\":true") != NULL;
        uint32_t ps = relay_parse_session(s);
        // 手机重连握手：手机声明在录制而 ESP 未录制(换电重启) -> 自动恢复 start；
        // 其余情况回 sync 让手机以 ESP 状态为准对齐。
        if (phone_rec && !g_recording) {
            relay_log_web("ESP phone reconnect declares recording, ESP idle: auto-resume start");
            relay_do_start(fd, ps, "phone-reconnect");
        } else {
            char pm[192];
            snprintf(pm, sizeof(pm), "{\"cmd\":\"sync\",\"recording\":%s,\"session\":%u,\"boot_id\":%u}",
                     g_recording ? "true" : "false", (unsigned)g_session, (unsigned)g_boot_id);
            relay_send(fd, pm);
            relay_status();
        }
    }
    else if (strstr(s, "\"role\":\"web\"")) { g_web_fd = fd; bool found=false; for(int i=0;i<4;i++) if(g_web_fds[i]==fd) found=true; if(!found) for(int i=0;i<4;i++) if(g_web_fds[i]<0){g_web_fds[i]=fd;break;} relay_status(); }
    else if (strstr(s, "\"type\":\"ping\"")) {
        int seq = 0; const char *q = strstr(s, "\"seq\":"); if (q) seq = atoi(q + 6);
        char out[128];
        long long t2 = esp_timer_get_time() / 1000;
        snprintf(out, sizeof(out), "{\"type\":\"pong\",\"seq\":%d,\"t2w\":%lld,\"t3w\":%lld}",
                 seq, t2, (long long)(esp_timer_get_time() / 1000));
        relay_send(fd, out);
    }
    else if (strstr(s, "\"cmd\":\"start\"")) { relay_do_start(fd, relay_parse_session(s), "web"); }
    else if (strstr(s, "\"cmd\":\"stop\"")) { relay_do_stop(fd); }
    else if (strstr(s, "\"cmd\"")) relay_send(g_phone_fd, s);
    else if (strstr(s, "\"type\":\"imu\"") || strstr(s, "\"type\":\"log\"")) relay_send_web(s);
    free(buf);
    return ESP_OK;
}
static void relay_status_task(void *arg) { (void)arg; while (1) {
    relay_status();
    // 看门狗：录制中 USB 超2秒无字节(A1没起流)自动重试 A5 25->电机->A5 20，每5秒最多一次
    int64_t now = esp_timer_get_time();
    int64_t last_rx = g_last_rx_us ? g_last_rx_us : g_rec_start_us;
    if (g_recording && g_vcp && last_rx && now - last_rx > 2000000 &&
        now - g_last_retry_us > 3000000) {
        g_last_retry_us = now; g_retry_count++;
        char m[160];
        snprintf(m, sizeof(m), "ESP watchdog: USB silent %lldms, retry scan #%u (A5 25->motor->A5 20)",
                 (long long)((now - last_rx) / 1000), (unsigned)g_retry_count);
        ESP_LOGW(TAG, "%s", m); relay_log_web(m);
        relay_motor_scan(false); vTaskDelay(pdMS_TO_TICKS(300)); relay_motor_scan(true);
        snprintf(m, sizeof(m), "ESP watchdog retry done txerr=%d motor=%d vcp=%d",
                 g_scan_cmd_err, g_motor_on?1:0, g_vcp?1:0);
        relay_log_web(m);
    }
    vTaskDelay(pdMS_TO_TICKS(1000)); } }
static esp_err_t relay_example(httpd_req_t *req) {
    char q[32] = {0}; httpd_req_get_url_query_str(req, q, sizeof(q));
    const unsigned char *data = EX1; int len = EX1_LEN;
    if (strstr(q, "n=2")) { data = EX2; len = EX2_LEN; }
    else if (strstr(q, "n=3")) { data = EX3; len = EX3_LEN; }
    httpd_resp_set_type(req, "application/json");
    httpd_resp_set_hdr(req, "Content-Encoding", "gzip");
    return httpd_resp_send(req, (const char *)data, len);
}
static void relay_start(void) {
    if (!g_boot_id) g_boot_id = esp_random() | 1;  // 每次上电不同，网页靠它发现重启
    httpd_config_t hc = HTTPD_DEFAULT_CONFIG();
    hc.server_port = 80;
    hc.stack_size = 8192;
    hc.max_open_sockets = 10;
    hc.lru_purge_enable = true;
    if (httpd_start(&g_http, &hc) != ESP_OK) return;
    httpd_uri_t root = {}; root.uri = "/"; root.method = HTTP_GET; root.handler = relay_root;
    httpd_uri_t ws = {}; ws.uri = "/ws"; ws.method = HTTP_GET; ws.handler = relay_ws; ws.is_websocket = true;
    httpd_register_uri_handler(g_http, &root);
    httpd_register_uri_handler(g_http, &ws);
    httpd_uri_t ex = {}; ex.uri = "/example"; ex.method = HTTP_GET; ex.handler = relay_example;
    httpd_register_uri_handler(g_http, &ex);
    xTaskCreate(relay_status_task, "relay_status", 3072, NULL, 3, NULL);
    xTaskCreate(relay_scan_tx_task, "scan_tx", 6144, NULL, 6, NULL);
    ESP_LOGI(TAG, "relay page ready");
}

extern "C" void app_main(void)
{
    g_lock = xSemaphoreCreateMutex();
    g_data_lock = xSemaphoreCreateMutex();
    g_dev_disconnected_sem = xSemaphoreCreateBinary();
    g_wifi_evt = xEventGroupCreate();
    g_usb_tx_sb = xStreamBufferCreate(24 * 1024, 1);
    g_ts_queue = xQueueCreate(16, sizeof(scan_ts_event_t));
    g_scan_queue = xQueueCreate(8, sizeof(scan_frame_t));
    assert(g_lock && g_data_lock && g_dev_disconnected_sem && g_wifi_evt && g_usb_tx_sb && g_ts_queue && g_scan_queue);

    ESP_LOGI(TAG, "=== A1 bridge (USB Host + WiFi TCP, DHCP/mDNS) start ===");

    xTaskCreate(wifi_reconnect_task, "wifi_reconnect", 3072, NULL, 4, NULL);
    wifi_init_sta();
    relay_start();
    xTaskCreate(tcp_server_task, "tcp_server", 6144, NULL, 5, NULL);
    xTaskCreate(tcp_tx_task, "tcp_tx", 4096, NULL, 5, NULL);
    xTaskCreate(ctrl_server_task, "ctrl_server", 4096, NULL, 5, NULL);
    xTaskCreate(ts_server_task, "ts_server", 4096, NULL, 4, NULL);
    xTaskCreate(stats_task, "stats", 3072, NULL, 3, NULL);

    // USB Host 安装
    usb_host_config_t host_config = {};
    host_config.skip_phy_setup = false;
    host_config.intr_flags = ESP_INTR_FLAG_LEVEL1;
    ESP_ERROR_CHECK(usb_host_install(&host_config));
    xTaskCreate(usb_lib_task, "usb_lib", 4096, NULL, 10, NULL);

    ESP_LOGI(TAG, "Installing CDC-ACM driver, registering CP210x VCP");
    ESP_ERROR_CHECK(cdc_acm_host_install(NULL));
    VCP::register_driver<CP210x>();

    const cdc_acm_host_device_config_t dev_config = {
        .connection_timeout_ms = 5000,
        .out_buffer_size = 1024,
        .in_buffer_size = 4096,
        .event_cb = handle_event,
        .data_cb = handle_rx,
        .user_arg = NULL,
    };

    while (true) {
        ESP_LOGI(TAG, "Waiting for CP2102 adapter board on USB port (5s)...");
        auto vcp = std::unique_ptr<CdcAcmDevice>(VCP::open(&dev_config));
        if (vcp == nullptr) {
            ESP_LOGW(TAG, "No VCP device found. Check: VBUS 5V? cable? adapter board?");
            continue;
        }
        ESP_LOGI(TAG, "CP2102 enumerated OK (VCP matched)");

        cdc_acm_line_coding_t line_coding = {
            .dwDTERate = 115200,
            .bCharFormat = 0,   // 1 stop bit
            .bParityType = 0,   // none
            .bDataBits = 8,
        };
        esp_err_t err = vcp->line_coding_set(&line_coding);
        if (err != ESP_OK) {
            ESP_LOGE(TAG, "line_coding_set failed: %s; retry", esp_err_to_name(err));
            vTaskDelay(pdMS_TO_TICKS(500));
            continue;
        }
        ESP_LOGI(TAG, "Line coding set: 115200 8N1");

        // 清掉可能残留的断开信号，再发布 vcp
        xSemaphoreTake(g_dev_disconnected_sem, 0);
        xSemaphoreTake(g_lock, portMAX_DELAY);
        g_vcp = vcp.get();
        set_motor_locked(false);   // 默认不转；等网页点“开始测量”发 MOTOR ON
        xSemaphoreGive(g_lock);
        if (g_recording) {  // A1 拔插/换电后 VCP 重连且仍在录制：自动恢复电机+scan
            ESP_LOGW(TAG, "[A1] VCP reconnected while recording: resume motor+scan");
            relay_log_web("ESP VCP reconnected while recording: resume motor+scan");
            relay_motor_scan(true);
        }

        // 等待设备断开（回调里 g_vcp 已置空并给信号量）
        xSemaphoreTake(g_dev_disconnected_sem, portMAX_DELAY);
        ESP_LOGI(TAG, "CP2102 removed, will re-enumerate");
    }
}
