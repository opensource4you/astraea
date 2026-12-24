### 調閱及設定 topic

`Topics` 頁面提供您調閱及設定 `topic`

#### 各頁面連結
- [topic 基本資訊](#調閱-topic-基本資訊) `topics`
- [partition 資訊](#調閱-partition-資訊) `partitions`
- [replica 資訊](#調閱-replica-資訊) `replicas`
- [topic 配置](#調閱-topic-配置) `configs`
- [topic 指標](#調閱-topic-指標) `metrics`
- [partition 下線情形](#調閱下線-partition) `Health` 頁面
- [建立 topic](#建立-topic) `create`

## 調閱 topic 基本資訊
`topics` 提供您
1. 查詢 topic 的資訊
2. 刪除指定 `topic`

![topic_basic](topic_basic.png)
* 可以透過過濾欄增加查詢條件，或點 `hide internal` 隱藏內部 topic。Ex: 下圖查詢`number of partition = 10` 的`topic`（舊版畫面）
![topic_basic](topic_basic_2.png)
* 選取要刪除的`topic`（可用 `Ctrl` / `Shift` 多選）後點擊下方的 `DELETE`，確認視窗會列出目標，輸入 `delete` 後才會刪除。沒有選取時 `DELETE` 不能按
![topic_delete](topic_delete_confirm.png)
* 在列上按右鍵可以直接跳到該 `topic` 的 `partitions`、`replicas`、`configs`、consumers 與 producers

## 調閱 partition 資訊
`partitions` 提供您
1. 查詢 `partition` 的資訊
2. 增加指定 `topic`的 `partition` 
3. 截斷指定 `partiton`的 `offset`

![topic_partition](topic_partition.png)
* 選取要修改的 `partition`，在下方填好設定後點擊 `ALTER`，確認後套用。`truncate offset to` 會刪除資料，因此一定要先選取

範例：篩選`topic=test1 && partition=0`套用以下設定（以下兩張為舊版畫面）
![topic_partition_setting](topic_partition_setting.png)
套用後如下圖所示
![topic_partition_alter](topic_partition_alter.png)

## 調閱 replica 資訊
`replicas` 提供您
1. 查詢 `replica` 的資訊
2. 搬移 `replica` 到指定 `broker` 或 `path`

![topic_replica](topic_replica.png)
* 過濾欄旁的 `leaders`、`not in-sync`、`offline`、`hide internal` 可以快速篩選
* 點擊下方 `MOVE`，在跳出的視窗勾選 broker 後套用。視窗會列出每台 broker 目前的 replica 數與資料量

![topic_replica_move](topic_replica_move.png)

範例：篩選`topic=test1`套用以下設定（以下兩張為舊版畫面）
![topic_replica_setting](topic_replica_setting.png)
套用後如下圖所示
![topic_replica_alter](topic_replica_alter.png)

## 調閱 topic 配置
`configs` 提供您查詢 topic 的參數設定，您可以透過搜尋欄位過濾參數的名稱，如下圖查詢有關 segment 的參數
各項屬性的意義 , 請參考 [Kafka官方網站](https://docs.confluent.io/platform/current/installation/configuration/topic-configs.html#confluent-key-schema-validation).

![topic_config](topic_config.png)
* 在表格中雙擊（或按右鍵選 `alter`）要修改的參數，跳出的視窗會帶入目前的值，修改後按 OK 套用到表格顯示的所有 `topic`；清空代表恢復預設值。broker、controller 與 cluster 的 `config` 頁面也是相同操作（下圖為舊版畫面）

範例：篩選`topic=test1`套用以下設定
![topic_config_setting](topic_config_setting.png)
套用後如下圖所示
![topic_config_alter](topic_config_alter.png)

## 調閱 topic 指標
`metrics` 提供您查詢 JVM metrics 的能力。
* 上方為各項指標您可以透過搜尋欄位過濾 
* 需要在 `Connection` 頁面輸入 `broker JMX port`
* 下圖查詢為各個 `topic` 的 `MessagesInPerSec` 指標（舊版畫面）
* 各項指標的意義 , 請參考 [Monitoring Kafka](https://docs.confluent.io/platform/current/kafka/monitoring.html#monitoring-ak)

![topic_metrics](topic_metrics.png)

## 調閱下線 partition
左側的 `Health` 頁面會在開啟時自動檢查叢集，`summary` 列出每項檢查的問題數量，`partition` 列出沒有 leader、無法寫入或副本不足的 `partition`，`topic` 列出閒置或資料不平均的 `topic`

![topic_health](topic_health.png)

## 建立 topic
`create` 提供您建立 topic 的能力
 * 名稱只能使用英數字、`.`、`_`、`-`，partition 與 replica 數留空時為 1
 * replica 數超過 broker 數時會先擋下並說明
 * 建立成功後會跳到 `topics` 並過濾出剛建立的 topic
 * 建立出的 Topic , 我們目前提供三個屬性的設定
   (Ex:`clean.policy`, `compression.type`, `delete.retention.ms` 可以用下拉式選單調整)
 * 各項屬性代表的意義 , 請參考 [Kafka官方網站](https://docs.confluent.io/platform/current/installation/configuration/topic-configs.html#confluent-key-schema-validation).

![topic_create](topic_create.png)
