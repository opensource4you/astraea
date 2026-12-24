### Astraea GUI

Astraea 提供簡單但實用的 Kafka GUI 工具，讓使用者方便調閱和查詢 Kafka 內部常用的資訊。 Astraea GUI 有幾個特色：

1. 安裝簡單，下載後即可執行，應用程式版不需要先安裝 Java
2. 操作簡單，每個頁面清楚顯示會呈現的資訊、同時搭配關鍵字搜尋快速調閱相關資訊
3. 原理簡單，全程使用 Kafka 官方 APIs

![overview](images/overview.png)

#### 文件連結

- [事前準備](./env/README.md)
- [連線到叢集](./setting/README.md)
- [查看與更新 broker](./broker/README.md)
- [調閱及設定 topic](./topic/README.md)
- [讀寫資料](./data/README.md)
- [調閱 client](./client/README.md)
- [檢視與創建管理 connector](./connector/README.md)
- [調閱及設定 quota](./quota/README.md)
- [查看軟體版本資訊](./about/README.md)

各頁面文件裡標示「舊版畫面」的圖片是改版前的截圖，欄位與操作方式相同，只有外觀不同。

#### 介面導覽

* 左側是導覽列，依用途分組：`Overview`、Cluster（`Brokers`、`Quorum`、`Features`）、Data（`Topics`、`Records`、`Clients`）、Integration（`Connectors`、`Quotas`）、Diagnostics（`Health`）、Application（`Connection`、`About`）。左上角的按鈕或 `Ctrl+B` 可以把導覽列收合成只剩圖示
* 上方顯示目前頁面的名稱與說明、搜尋（`Ctrl+K`）、目前連線的叢集（點了回到 `Connection`）、重新整理、深色 / 淺色主題、訊息紀錄與快捷鍵說明
* 每個頁面上方的頁籤是該頁的子頁面，例如 `Topics` 有 `topics`、`partitions`、`replicas`、`configs`、`metrics`、`create`。程式會記住每頁上次停留的頁籤與上次關閉時所在的頁面
* 最下方顯示連線狀態、最後一則訊息（點了可看完整紀錄）與執行中的請求數
* `Overview` 列出叢集的 broker、controller、topic、partition、consumer group 數量與資料量，以及沒有 leader、無法寫入、副本不足的 partition 數量和每台 broker 的負載。點卡片可以跳到對應的頁面
* 尚未連線時，各頁面會顯示 `Go to connection` 按鈕

#### 表格

![table](images/topics.png)

* 過濾欄可以直接輸入文字，或用 `欄位=值` 的條件，支援 `*` 與 `?` 萬用字元，以及 `=`、`!=`、`==`、`>`、`>=`、`<`、`<=`，多個條件用 `&&` 或 `||` 連接，例如 `topic=order* && size>10GB`。`欄位=` 代表該欄位是空的。語法有錯時過濾欄會標紅並說明原因。過濾欄右側的 `?` 會列出可以直接套用的範例，`↑` / `↓` 可叫出先前用過的條件，`Esc` 清除
* 過濾欄旁的按鈕是常用條件，例如 `Topics` 的 `hide internal`、`replicas` 的 `not in-sync` 與 `offline`、`Clients` 的 `has lag`
* 點欄位標題可以排序。數字、容量與時間是依實際大小排序。重新整理後排序、欄寬與選取都會保留
* 可以用 `Ctrl` / `Shift` 選取多列。下方的動作按鈕（例如 `MOVE`、`ALTER`）會套用到選取的列，沒有選取時套用到表格顯示的所有列，按鈕上會寫出會動到幾列。`DELETE` 這類無法復原的動作一定要先選取，並且要輸入 `delete` 才能確認
* 在列上雙擊、按 `Space` 或右鍵選 `details`，右側會逐欄顯示整列的內容，JSON 會自動排版，每個值都可以單獨複製

  ![details](images/details.png)

* 右鍵選單還可以複製儲存格 / 整列（JSON）/ 欄名、以該值過濾或排除，以及跳到同一個 topic、group 或 broker 的其他頁面（例如在 `topics` 的某一列選 `partitions of ...`）
* `auto` 可以設定每 5 / 10 / 30 / 60 秒自動重新整理（只在頁面顯示時執行）。`transpose` 把列與欄對調，適合欄位很多的 `configs`。`export` 可以把目前顯示的列存成或複製成 CSV / JSON

#### 搜尋頁面與動作

按 `Ctrl+K`（或點上方的搜尋）後輸入關鍵字，可以跳到任何頁面與子頁面，或執行重新整理、匯出、切換主題等動作。

![palette](images/palette.png)

#### 快捷鍵

macOS 請把 `Ctrl` 換成 `Command`。在程式內按 `F1` 也可以看到這份列表。

| 按鍵 | 動作 |
|---|---|
| `Ctrl+K` | 搜尋頁面與動作 |
| `Ctrl+1` ... `Ctrl+9` | 依導覽列的順序開啟頁面 |
| `Ctrl+Tab` / `Ctrl+Shift+Tab` | 下一個 / 上一個子頁面 |
| `Alt+←` / `Alt+→` | 回到上一個 / 下一個看過的頁面 |
| `F5` 或 `Ctrl+R` | 重新整理目前頁面 |
| `Ctrl+F` | 跳到過濾欄 |
| `Esc` | 清除過濾、關閉面板或取消選取 |
| `↑` / `↓`（在過濾欄） | 叫出先前用過的過濾條件 |
| `Ctrl+E` | 把表格匯出成 CSV |
| `Ctrl+A` | 選取表格的所有列 |
| `Ctrl+C` | 複製點選的儲存格（或選取的列） |
| `Ctrl+Shift+C` | 把所有列複製成 CSV |
| `Space` | 顯示選取列的詳細內容 |
| `Enter` | 修改選取的列（或顯示詳細內容） |
| `Ctrl+B` | 收合 / 展開導覽列 |
| `Ctrl+L` | 顯示訊息紀錄 |
| `Ctrl+Shift+L` | 切換深色 / 淺色主題 |
| `Ctrl` `+` / `Ctrl` `-` / `Ctrl+0` | 放大 / 縮小 / 還原字體 |
| `F1` | 顯示快捷鍵列表 |

#### 外觀與設定檔

* 主題、字體大小、視窗大小與位置、導覽列是否收合、最近的連線都會記住，存放在使用者家目錄的 `.astraea/gui.properties`

  ![light](images/light.png)
