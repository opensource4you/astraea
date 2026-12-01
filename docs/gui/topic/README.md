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

## 調閱 topic 基本資訊
`basic` 提供您
1. 查詢 topic 的資訊
2. 刪除指定 `topic`

![topic_basic](topic_basic.png)
* 可以透過搜尋欄，增加查詢條件（支援Regex) Ex: 下圖查詢`number of partition = 10` 的`topic`
![topic_basic](topic_basic_2.png)
* 篩選後的`topic`可以點擊下方`DELETE`按鈕，確認後進行刪除
![topic_basic_delete](topic_basic_delete.png)

## 調閱 partition 資訊
`partition` 提供您
1. 查詢 `partition` 的資訊
2. 增加指定 `topic`的 `partition` 
3. 截斷指定 `partiton`的 `offset`

![topic_partition](topic_partition.png)
* 在下方填好設定後點擊 `ALTER`，確認後套用。

範例：篩選`topic=test1 && partition=0`套用以下設定
![topic_partition_setting](topic_partition_setting.png)
套用後如下圖所示
![topic_partition_alter](topic_partition_alter.png)

## 調閱 replica 資訊
`replica` 提供您
1. 查詢 `replica` 的資訊
2. 搬移 `replica` 到指定 `broker` 或 `path`

![topic_replica](topic_replica.png)
* 點擊下方 `MOVE`，在跳出的視窗勾選 broker 後套用。

範例：篩選`topic=test1`套用以下設定
![topic_replica_setting](topic_replica_setting.png)
套用後如下圖所示
![topic_replica_alter](topic_replica_alter.png)

## 調閱 topic 配置
`config` 提供您查詢 topic 的參數設定，您可以透過搜尋欄位過濾參數的名稱，如下圖查詢有關 segment 的參數
各項屬性的意義 , 請參考 [Kafka官方網站](https://docs.confluent.io/platform/current/installation/configuration/topic-configs.html#confluent-key-schema-validation).

![topic_config](topic_config.png)
* 在表格中雙擊（或按右鍵選 `alter`）要修改的參數，跳出的視窗會帶入目前的值，修改後按 OK 套用到表格顯示的所有 `topic`；清空代表恢復預設值。表格沒列出的參數可以點下方 `ALTER` 從選單挑選。broker、controller 與 cluster 的 `config` 頁面也是相同操作（下圖為舊版畫面）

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
