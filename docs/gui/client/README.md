### client

`Clients` 頁面提供您:
* 查詢 `consumer` `producer` `transaction` 的資訊。
* 讀寫資料的 `read` `write` `import csv` 在 [Records](../data/README.md) 頁面

- [consumer](#consumer)
- [producer](#producer)
- [transaction](#transaction)

## consumer
`consumer` 提供您查詢 consumer 的資訊
* consumer group 與 share group 列在同一張表，可用 `type` 欄位區分
* 尚未提交 offset 的 partition 不會顯示 `lag`
* `groups` 頁籤提供每個 group 的成員數與總 `lag`，可用 `has lag`、`no members` 快速篩選
* 可以透過搜尋欄，增加查詢條件（支援Regex) 
![client_consumer](client_consumer.png)

## producer

`producer` 提供您查詢 producer 的資訊
* 可以透過搜尋欄，增加查詢條件（支援Regex)

***注意：只有 idempotent producer 的資訊可供查詢** ([Idempotent Producer介紹](https://kafka.apache.org/documentation/#producerconfigs_enable.idempotence))
![client_producer](client_producer.png)

## transaction
`transaction` 提供您查詢 transaction 的資訊
* 可以透過搜尋欄，增加查詢條件（支援Regex)
![client_transaction](client_transaction.png)