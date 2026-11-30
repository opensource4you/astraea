### 調閱及設定 topic

`topic` 頁面提供您調閱及設定 `topic`

#### 各頁面連結
- [topic 基本資訊](#調閱-topic-基本資訊) `basic`
- [partition 資訊](#調閱-partition-資訊) `partition`
- [replica 資訊](#調閱-replica-資訊) `replica`
- [topic 配置](#調閱-topic-配置) `config`
- [topic 指標](#調閱-topic-指標) `metrics`
- [partition 下線情形](#調閱下線-partition) `health`
- [建立 topic](#建立-topic) `create`
- [讀取資料](#read) `read`
- [寫入資料](#write) `write`
- [匯入 csv](#import-csv) `write` 裡的 `csv file`

## 調閱 topic 基本資訊
`basic` 提供您
1. 查詢 topic 的資訊
2. 刪除指定 `topic`

![topic_basic](topic_basic.png)
* 可以透過搜尋欄，增加查詢條件（支援Regex) Ex: 下圖查詢`number of partition = 10` 的`topic`
![topic_basic](topic_basic_2.png)
* 篩選後的`topic`可以透過勾選`enable`後，點擊下方`DELETE`按鈕進行刪除
![topic_basic_delete](topic_basic_delete.png)

## 調閱 partition 資訊
`partition` 提供您
1. 查詢 `partition` 的資訊
2. 增加指定 `topic`的 `partition` 
3. 截斷指定 `partiton`的 `offset`

![topic_partition](topic_partition.png)
* 透過勾選下方 `enable` 進行設定，點擊 `ALTER` 套用。

範例：篩選`topic=test1 && partition=0`套用以下設定
![topic_partition_setting](topic_partition_setting.png)
套用後如下圖所示
![topic_partition_alter](topic_partition_alter.png)

## 調閱 replica 資訊
`replica` 提供您
1. 查詢 `replica` 的資訊
2. 搬移 `replica` 到指定 `broker` 或 `path`

![topic_replica](topic_replica.png)
* 透過勾選下方 `enable` 進行設定，點擊 `ALTER` 套用。

範例：篩選`topic=test1`套用以下設定
![topic_replica_setting](topic_replica_setting.png)
套用後如下圖所示
![topic_replica_alter](topic_replica_alter.png)

## 調閱 topic 配置
`config` 提供您查詢 topic 的參數設定，您可以透過搜尋欄位過濾參數的名稱，如下圖查詢有關 segment 的參數
各項屬性的意義 , 請參考 [Kafka官方網站](https://docs.confluent.io/platform/current/installation/configuration/topic-configs.html#confluent-key-schema-validation).

![topic_config](topic_config.png)
* 透過勾選下方 `enable` 進行設定，點擊 `ALTER` 套用。

範例：篩選`topic=test1`套用以下設定
![topic_config_setting](topic_config_setting.png)
套用後如下圖所示
![topic_config_alter](topic_config_alter.png)

## 調閱 topic 指標
`metrics` 提供您查詢 JVM metrics 的能力。
* 上方為各項指標您可以透過搜尋欄位過濾 
* 下圖查詢為各個 `topic` 的 `MessagesInPerSec` 指標
* 各項指標的意義 , 請參考 [Monitoring Kafka](https://docs.confluent.io/platform/current/kafka/monitoring.html#monitoring-ak)

![topic_metrics](topic_metrics.png)

## 調閱下線 partition
左側的 `health` 會在開啟時自動檢查叢集，`summary` 列出每項檢查的問題數量，`partition` 列出沒有 leader、無法寫入或副本不足的 `partition`，`topic` 列出閒置或資料不平均的 `topic`

![topic_health](topic_health.png)

## 建立 topic
`create` 提供您建立 topic 的能力，如下圖建立名稱為 first_topic 的 `topic`
 * 建立出的 Topic , 我們目前提供三個屬性的設定
   (Ex:`clean.policy`, `compression.type`, `delete.retention.ms` 可以用下拉式選單調整)
 * 各項屬性代表的意義 , 請參考 [Kafka官方網站](https://docs.confluent.io/platform/current/installation/configuration/topic-configs.html#confluent-key-schema-validation).

![topic_create](topic_create.png)

## read
`read` 提供您調閱 `topic` 資料
* 可以透過搜尋欄，增加查詢條件（支援Regex)
* records：預期取得多少幾筆資料
* timeout：可以等待多久時間（直到資料回傳）
![client_read](../client/client_read.png)


## write
`write` 上方可以切換資料來源：`single record` 提供您單筆 `Key\Value` 寫入指定的`topic` 和 `partition`，`csv file` 則是從檔案匯入（見下一節）
![client_producer](../client/client_write.png)


## import csv

`write` 頁面的 `csv file` 提供您讀取 csv 資料並匯入 `topic` 中

讀取檔案
- `lines`：指定讀取行數上限
- `open` ：選取欲讀取之檔案

![client_import_csv](../client/client_import_csv.png)

完成讀取後
- 填好設定後點擊 `PUSH`，確認後寫入資料。
- `topic`：寫入之目標 `topic`
- `format`：格式選擇 `csv` `json`

範例：讀取檔案後套用以下設定
![client_import_csv_setting](../client/client_import_csv_setting.png)
套用後如下圖所示，可以讀取到剛寫入的資料
![client_import_csv_push](../client/client_import_csv_push.png)
