idf_component_register(
    SRCS "main.cpp"
    INCLUDE_DIRS "."
    PRIV_REQUIRES usb esp_wifi esp_netif esp_event nvs_flash lwip mdns esp_timer esp_http_server
    )
