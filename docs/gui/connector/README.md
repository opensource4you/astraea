### connector

在 `Connection` 頁面填入 `Kafka Connect url` 後，即可以在 `Connectors` 頁面檢視與管理`worker`。尚未填寫時，頁面會顯示前往 `Connection` 的按鈕。本頁的圖片皆為舊版畫面

此專案建立之`worler`預設`plugin`位置在`tmp/worker-plugins`

- [connectors](#connectors)
- [tasks](#tasks)
- [create](#create)
- [workers](#workers)
- [plugins](#plugins)

### connectors

檢視當前`worker`所執行中的`connector`其名稱、狀態與參數內容，如需要可以在此頁面刪除`connector`

![connector_basic_1.png](connector_basic_1.png)

### tasks

當下`worker`所執行之`task`創建資訊與其當下統計之狀態

當`task`有出現`error`時，會在`error` field 展示其 exception 內容

![connector_task_1.png](connector_task_1.png)
*因缺少`jar`檔，因此出現錯誤並顯示在 `error` field中*

### create

可以透過 gui 在此 `worker`創建所需要之`connector`，創建完成時會在下方顯示創造出來的`connector`

![connector_create_1.png](connector_create_1.png)

### workers

顯示當下所執行之 `worker`，包含資訊有執行`connector`,`task`數量、版本與`cluster id`等資訊

![connector_active_workers_1.png](connector_active_workers_1.png)

### plugins

可以檢視此`worker`以安裝之`plugin`資訊與其文件，兩者都可以透過`query`進行搜尋與過濾

![connector_plugin_1.png](connector_plugin_1.png)
*此`worker`所有可使用之`plugin`與相關資訊*

![connector_plugin_2.png](connector_plugin_2.png)
*`plugin`的其說明文件，有其所需之參數之說明*