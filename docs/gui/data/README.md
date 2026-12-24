### data

`Records` 頁面提供您直接讀寫 `topic` 內的資料

- [read](#read)
- [write](#write)
- [import csv](#import-csv)
- [generate](#generate)

## read
`read` 提供您調閱 `topic` 資料
* topics：要讀取的 `topic`，多個用逗號分隔，可以用 `*`（例如 `orders,payment-*`）。留空代表讀取所有非內部的 `topic`
* records：每個 partition 讀取最新的幾筆資料
* timeout：可以等待多久時間（直到資料回傳），例如 `3s`、`500ms`
* 讀回的資料可以透過過濾欄增加查詢條件。在列上雙擊可以在右側看到完整的 key 與 value，JSON 會自動排版
![client_read](../client/client_read.png)


## write
`write` 提供您單筆 `Key\Value` 寫入指定的`topic` 和 `partition`。`partition` 留空時依 key 決定，`timestamp` 留空時為目前時間
![client_producer](../client/client_write.png)


## import csv

`import csv` 提供您讀取 csv 資料並匯入 `topic` 中

讀取檔案
- `lines`：指定讀取行數上限
- `open` ：選取欲讀取之檔案

![client_import_csv](../client/client_import_csv.png)

完成讀取後
- 填好設定後點擊 `PUSH`，確認後寫入資料。
- `topic`：寫入之目標 `topic`
- `format`：格式選擇 `csv` `json`

範例：讀取檔案後套用以下設定（以下兩張為舊版畫面）
![client_import_csv_setting](../client/client_import_csv_setting.png)
套用後如下圖所示，可以讀取到剛寫入的資料
![client_import_csv_push](../client/client_import_csv_push.png)

## generate

`generate` 提供您快速寫入指定總量的隨機資料，方便驗證叢集行為

* `size` 為要寫入的總量，例如 `500MB`、`1GB`
* `record size` 為每筆資料的大小，預設 `1KB`
* `keys` 為不同 key 的數量，留空代表不帶 key
* 寫入過程中可以點擊 `STOP` 中止
* 資料內容為隨機位元組，幾乎無法壓縮。此功能只用來準備資料，顯示的速率不適合當作效能評測
