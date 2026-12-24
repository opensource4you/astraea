### 連線到叢集

Astraea GUI 使用 Kafka APIs 與 JMX APIs 來協助管理叢集，因此使用 Astraea GUI 的第一步是在 `Connection` 頁面設定要連線的叢集：

![setting](setting.png)

* 最上方選擇 `existing cluster`（連到既有叢集）或 `local cluster (started by GUI)`（由 GUI 啟動本地叢集）

* `bootstrap servers` : broker 的 `host:port`，多台用逗號分隔，讓 Astraea GUI 發送 admin request。格式不對時會直接標示在欄位下方

* `broker JMX port`（非必要）: 叢集如果有開啟對外的 `jmx` 服務，建議設定，Astraea GUI 可透過 `jmx` 提供 `metrics` 查詢功能

* `Kafka Connect url`（非必要）: Kafka Connect worker 的 `host:port`，讓 Astraea GUI 取得 worker 以及 connector 的相關資訊

* `Kafka Connect JMX port`（非必要）: worker 的 jmx port

設定好之後點擊 `CONNECT`，或在任一欄位按 `Enter`。連線成功後會自動跳到 `Overview`，視窗上方與標題也會顯示目前連線的叢集。15 秒內連不上會顯示錯誤，不會一直等待。

### 最近的連線

* 連線成功過的設定會保留最近 8 筆，列在頁面上方的 `recent connections`，點一下就會帶入欄位。在上面按右鍵可以移除
* 勾選 `connect to the latest cluster automatically at startup` 後，下次啟動會自動連上最近一次的叢集
* 連線後可以用 `DISCONNECT` 中斷連線
* 設定存放在使用者家目錄的 `.astraea/gui.properties`。舊版存放在暫存目錄的設定會自動搬過來

### 沒有叢集可以連？

選擇 `local cluster (started by GUI)` 後按 `CONNECT`，`Astraea GUI` 會在自己的行程內啟動一個單節點的 `Kafka` 叢集並且自動連上，
方便試用各個頁面的功能。該叢集的資料存放在暫存目錄，關閉 `Astraea GUI` 後即消失，因此關閉視窗時會先詢問。
