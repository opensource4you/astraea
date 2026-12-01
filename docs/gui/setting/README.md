### 設定 Astraea GUI

Astraea GUI 使用 Kafka APIs 與 JMX APIs 來協助管理叢集，因此使用 Astraea GUI 的第一步是先設定要連線的叢集（下圖為舊版畫面）：

![setting](setting.png)

* 最上方選擇 `existing cluster`（連到既有叢集）或 `local cluster (started by GUI)`（由 GUI 啟動本地叢集）

* `bootstrap servers` : broker 的 `host:port`，讓 Astraea GUI 發送 admin request

* `broker JMX port`（非必要）: 叢集如果有開啟對外的 `jmx` 服務，建議設定，Astraea GUI 可透過 `jmx` 提供 `metrics` 查詢功能

* `Kafka Connect url`（非必要）: Kafka Connect worker 的 `host:port`，讓 Astraea GUI 取得 worker 以及 connector 的相關資訊

* `Kafka Connect JMX port`（非必要）: worker 的 jmx port

**最後，當您設定好上述資訊後，千萬別忘了點擊 `CONNECT`，如果該些資訊能提供正常的連線服務，下方會顯示出成功連線的資訊。**
### 沒有叢集可以連？

選擇 `local cluster (started by GUI)` 後按 `CONNECT`（或是 `bootstrap servers` 留空），`Astraea GUI` 會在自己的行程內啟動一個單節點的 `Kafka` 叢集並且自動連上，
方便試用各個分頁的功能。該叢集的資料存放在暫存目錄，關閉 `Astraea GUI` 後即消失。上次連線過的 `bootstrap servers` 會被記住，但不影響這個選項。
