### 查詢 replicas
- [replicas 基本資訊](#調閱-replicas-基本資訊) 
- [replicas 搬移](#搬移-replicas) 

## 調閱 replicas 基本資訊
`Topics` 頁面的 `replicas` 頁籤提供您查詢 `kafka replica` 的資訊
* 預設會查詢所有 `replicas` , 並且印出所有資訊 
![all replicas](replica_all.png)

* 可以透過搜尋欄，增加查詢條件（支援Regex)
* `replica` 的各種狀態（leader、preferred、in-sync、offline、future、adding、removing、internal）合併顯示在 `state` 欄位，例如輸入 `state=*in-sync*` 或直接輸入 `in-sync` 查詢同步中的 `replica`（下圖為舊版畫面）

![syncing replicas](replica_inSync.png)

* Ex: 輸入 `offline` 查詢下線的 `replica`（下圖為舊版畫面）
![offline replicas](replica_isOffline.png)

## 搬移 replicas
下方的`move to broker`提供您將`replica` 搬移到不同的broker上
* 建立多個Brokers 
1. 使用者可以透過搜尋欄，增加查詢條件（支援Regex),來選出要搬移的replica 
2. 點擊 `MOVE`，在跳出的視窗勾選要放置 `replica` 的 broker（勾選順序即 replica 順序，第一個為 preferred leader），需要時可從下拉選單指定資料夾，按 OK 後開始搬移（下圖為舊版畫面）
![offline_replicas](replica_move_success.png)

