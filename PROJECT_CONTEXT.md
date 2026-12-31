# HKBus — 項目交接與完整背景文件 (`PROJECT_CONTEXT.md`)

> **給接手嘅 Antigravity Agent（包括手機版 Remote Agent）**：開工前請先完整閱讀本文件。所有已拍板嘅設計決定、技術避坑位同 Phase 2–4 路線圖均已整理於此。請以**香港繁體中文（廣東話口語風格）**同用戶溝通；App 介面則維持 `zh-HK` / `en-HK` 雙語。

---

## 1. 項目概覽與部署資訊

* **項目名稱**：**HKBus**（香港巴士實時到站 PWA）
* **核心理念**：100% 沿用 UKBus (`index-v6.html`) 驗證過嘅單檔零建置工具 PWA 設計語言（7 套全介面主題、iOS Safe Area、Pull-to-Refresh、左滑刪除、上下分屏 OSM 地圖、智能反灰 Numpad），結合 `hkbus.app` 嘅香港本土通勤體驗，做到**零廣告、零帳號、零月費（\$0/月）、秒開即用**。
* **GitHub Repository**：`https://github.com/iamwaishing/hkbus-pwa`
* **線上網址（GitHub Pages）**：`https://iamwaishing.github.io/hkbus-pwa/`
* **架構特點**：全靜態 GitHub Pages 部署 + 前端直連 `data.gov.hk` 官方實時 ETA API（Phase 1 完全免 Cloudflare Worker）。

---

## 2. 已拍板嘅關鍵設計決定（請勿自行改回或推翻）

1. **名稱與 Icon**：
   * App 名稱固定叫 **`HKBus`**。
   * Icon 沿用「圓角底＋水滴 Pin＋巴士＋訊號波」構圖，採用**香港紅金配色**（紅底 `#E11D2E → #B91C1C → #7F1D1D` ＋ 金色訊號波／路線牌／車頭燈 `#FACC15 / #FDE047`），以內嵌 SVG 動態生成 favicon、180px `apple-touch-icon` 同 512px PWA manifest icon。
2. **底部導航列維持 4 分頁**：
   * `附近 (nearby)` / `路線 (routes)` / `收藏 (saved)` / `設定 (settings)`。
   * 點對點轉乘規劃（P2P `規劃` 分頁）**留待 Phase 4**，暫不加入。
3. **「附近」頁嚴格 GPS 模式**：
   * **不設預設地區**（例如唔好預設跳去旺角／中環）。未授權或未取得 GPS 時，畫面顯示清晰嘅開啟定位提示卡及按鈕。
4. **聯營線永遠自動合併按時間排序**：
   * 聯營線（如 `104`、`112`、`170`、`681`、`968`）永遠自動並行拉取九巴／龍運＋城巴實時 ETA，合併按到站時間順序排列，每班顯示 `九巴` / `龍運` / `城巴` 迷你膠囊。
   * **設定頁唔需要「聯營線合併開關」**（已按用戶要求移除）。
5. **地圖路線軌跡**：
   * 一律優先使用香港政府 **CSDI `FB_ROUTE_LINE` 真實道路幾何（Waypoints）** 繪製貼齊馬路嘅路線（僅於新路線未有 CSDI 資料時 fallback 去車站連線）。
6. **單檔前端原則**：
   * `index.html` 維持單檔零 bundler（Tailwind CDN + Leaflet OSM CDN + 內嵌 JS/CSS），確保日後只改 UI Commit 上去時 GitHub Actions 可於 ~30 秒快取秒速部署。

---

## 3. 現有檔案結構與數據模型

```text
hkbus-pwa/
├── index.html                        # 單檔 HKBus PWA 前端（完整 Phase 1）
├── scripts/
│   └── build_hkbus.py                # 純 Python 3 標準庫建置腳本（零第三方依賴）
├── worker/
│   └── hkbus-proxy.js                # 預留畀 Phase 2 用嘅 Cloudflare Worker 範本（MTR Bus / NLB / 交通消息）
├── .github/
│   └── workflows/
│       └── update-hkbus.yml          # GitHub Actions 快取前端部署 ＋ 每日 04:30 HKT 自動同步數據 ＋ version.json
├── PROJECT_CONTEXT.md                # 本交接文件
├── README.md
└── .gitignore                        # 忽略本地 data/ 與 _site/
```

### 靜態數據產出（由 `scripts/build_hkbus.py --out-dir data` 生成，耗時 ~77 秒）
* **覆蓋規模（Phase 1）**：`1,087` 條路線（KMB `621`、LWB `66`、CTB `306`、自動合併聯營線 `94`）、`9,360` 個車站、`982 / 1,087` 條線具 CSDI 真實道路軌跡、`2,171` 組逐站分段收費與班距表、`34` 個 2026–2027 香港公眾假期。
* **JSON 分片格式**：
  * `data/meta.json`：`generatedAt`、`generatedDate`、`counts`、`holidays`（`YYYYMMDD` 陣列，用於班次表自動選中紅日）。
  * `data/routes_summary.json`：路線總索引（供 Numpad Trie、`路線` 頁及 `🔤 文字搜尋` 關鍵字 `kw` 使用），欄位精簡：`id, n, op, ops, c, tc, oTc, oEn, dTc, dEn, iTc, iEn, iOTc, iOEn, iIdx, f, circ, oV, iV, kw`。
  * `data/stops_compact.json`：`[stopKey, nameTc, nameEn, pole, lat, lng]` 精簡陣列（`co`／`rawId` 由 `stopKey` 拆出，供「附近」及「同站其他路線」秒速計距離）。
  * `data/stop_routes_map.json`：`stopKey -> [[routeId, dirIdx, seq, serviceType, apiDir, unifiedStopIdOrEmpty], ...]`（只收錄主線方向，且 `unifiedStopId === stopKey` 時存 `""` 以大幅瘦身）。
  * `data/routes/<routeId>.json`：單線完整資料（含 `directions[]`，每方向有 `dirId, isVariant, serviceType, variantLabelTc/En, kmbDir, ctbDir, fare, journeyMins, schedule.{wk,sat,sun}, path[[lat,lng]...], stops[]`，每個站同時記住 `kmbId/kmbSeq` 與 `ctbId/ctbSeq`、`pole` 站柱編號、`fare`、`twoWay`、`minFare`、`offsetMins`）。

---

## 4. 官方免費 API 清單（100% `data.gov.hk` + CSDI）

### Phase 1 已接入（全部前端直連免 Key、免 Worker）
* **KMB / LWB 靜態**：
  * `https://data.etabus.gov.hk/v1/transport/kmb/route/`
  * `https://data.etabus.gov.hk/v1/transport/kmb/stop`
  * `https://data.etabus.gov.hk/v1/transport/kmb/route-stop`
* **KMB / LWB 實時 ETA**：
  * 單站單線：`https://data.etabus.gov.hk/v1/transport/kmb/eta/{stop_id}/{route}/{service_type}`
  * 單站全線（用於「附近」與「同站其他路線」批量抓取）：`https://data.etabus.gov.hk/v1/transport/kmb/stop-eta/{stop_id}`
* **CTB 城巴靜態與實時 ETA**：
  * `https://rt.data.gov.hk/v2/transport/citybus/route/CTB`
  * `https://rt.data.gov.hk/v2/transport/citybus/route-stop/CTB/{route}/{outbound|inbound}`
  * `https://rt.data.gov.hk/v2/transport/citybus/stop/{stop_id}`
  * `https://rt.data.gov.hk/v2/transport/citybus/eta/CTB/{stop_id}/{route}`
* **運輸署票價、班距、公眾假期、行車時間**：
  * `https://static.data.gov.hk/td/routes-fares-xml/ROUTE_BUS.xml`
  * `https://static.data.gov.hk/td/pt-headway-tc/gtfs.zip`（內含 `fare_attributes.txt` 分段收費 `route_id-route_seq-on_seq-off_seq`、`frequencies.txt`、`calendar.txt`、`calendar_dates.txt`、`stop_times.txt`）
* **CSDI 真實道路幾何**：
  * `https://portal.csdi.gov.hk/server/services/common/td_rcd_1638844988873_41214/MapServer/WFSServer?service=WFS&request=GetFeature&typenames=FB_ROUTE_LINE&outputFormat=geojson&count=500&startIndex={offset}`

### Phase 2 待接入端點
* **專線小巴 (GMB)**（✅ 支援 CORS 直連）：`https://data.etagmb.gov.hk/eta/route-stop/{route_id}/{route_seq}/{stop_seq}` 及 `eta/stop/{stop_id}`
* **輕鐵 (LRT)**（✅ 支援 CORS 直連）：`https://rt.data.gov.hk/v1/transport/mtr/lrt/getSchedule?station_id={id}`
* **港鐵 (MTR)**（✅ 支援 CORS 直連）：`https://rt.data.gov.hk/v1/transport/mtr/getSchedule.php?line={line}&sta={sta}`
* **新大嶼山巴士 (NLB)**（⚠️ 建議經 `worker/hkbus-proxy.js`）：`https://rt.data.gov.hk/v2/transport/nlb/stop.php?action=estimatedArrivals&routeId={id}&stopId={id}&language=zh`
* **港鐵巴士 (MTR Bus)**（⚠️ 必須經 `worker/hkbus-proxy.js` 做 POST 轉發）：`https://rt.data.gov.hk/v1/transport/mtr/bus/getSchedule`

---

## 5. 已踩過並已修好嘅技術坑（改碼時務必保持）

1. **Fallback 示範快取陷阱**：
   * 切勿喺 boot 時將 `FALLBACK_HK_ROUTES` 預先塞入 `state.routeDetailsCache`；`fetchRouteDetail()` 同 `ensureStopsIndexLoaded()` 必須先 `await state.dataInitPromise`，確認 `!state.dataConnected` 先至用 fallback，否則 `104`/`1A`/`A21` 會誤讀 2 站示範資料。
2. **九巴 `data.etabus.gov.hk` 於 GitHub Actions 出現 HTTP 403 WAF**：
   * `build_hkbus.py` 必須保留標準 Chrome `User-Agent`、`Accept-Encoding: gzip`、九巴 3 個端點順序抓取（間隔 `0.5s`）＋ 遇 403 自動改用 `curl --http2` 重試同尾部斜線備援。
3. **GitHub Actions Cache Prefix Restore 陷阱**：
   * `actions/cache/restore@v4` 用 `restore-keys` 命中時 `cache-hit` 會回傳 `'false'`，因此 `update-hkbus.yml` 必須用 `[ -f _site/data/routes_summary.json ]` 檢查是否已有快取數據，並且喺每日更新失敗時安全沿用舊快取，確保不會中斷 Pages 部署。
4. **循環線重複站點過濾**：
   * 前端呼叫九巴／城巴 ETA 必須同時比對 `dir` 同 `seq`，避免去程同回程班次撈亂。
5. **附近頁與同站電子站牌防限流**：
   * 九巴優先呼叫 `stop-eta/{stop_id}` 整批拉取；城巴用 6 併發池（`etaPool`）＋ `IntersectionObserver` 可視區域懶載入 ＋ 20 秒記憶體快取。

---

## 6. 項目進度與後續路線圖（Roadmap）

### ✅ Phase 1（已完成並上線）
* 九巴 ＋ 龍運 ＋ 城巴 ＋ 聯營線自動合併
* CSDI 真實道路軌跡 ＋ 單線「⏱️ 預算落車」（高亮 CSDI 路段 ＋ 分段車費計算）＋ Google Maps 掣
* 4 分頁 UI（7 套主題、淺／深色跟隨系統、iOS Safe Area、PWA 提示、下拉更新、`version.json` 溫和更新提示、左滑刪除收藏＋開頁自動拉實時 ETA）
* 智能反灰 Numpad ＋ **`🔤 文字搜尋切換`**（中英文搜地名／車站／路線）＋ `最近瀏覽`
* **`🚏 同站其他路線`**（50 米內電子站牌彈窗）＋ **`🗓️ 班次與分段車費`**（平日／六／日及公眾假期班距表＋八達通雙向分段提示）
* GitHub Actions 自動部署與每日凌晨 04:30 HKT 數據同步

### 🔲 Phase 2（下一步：全港交通全覆蓋）
1. 喺 `build_hkbus.py` 及前端接入：**專線小巴（GMB）**、**新大嶼山巴士（NLB）**、**港鐵巴士（MTR Bus）**、**輕鐵（LRT）**、**港鐵（MTR）**。
2. 部署 `worker/hkbus-proxy.js` 到 Cloudflare Worker 免費層（處理 MTR Bus POST 與 NLB CORS）。
3. 「附近」及「路線」頂部篩選晶片升級為交通工具類別：`全部` / `巴士` / `專線小巴` / `港鐵·輕鐵`（並保留營辦商配色牌，如小巴綠 `#059669`、港鐵深藍 `#1E3A8A`）。

### 🔲 Phase 3（香港通勤進階體驗）
1. **收藏自訂分組標籤**（如 `全部`、`返工`、`放工`、`屋企樓下`）＋ 上下排序。
2. **免帳號備份搬家**：設定頁提供「複製備份碼／貼上還原」。
3. **車站快捷功能強化**：一鍵開 Google Maps **步行導航／睇街景** ＋ **WhatsApp 分享車站實時連結**（支援 URL query deep-link 直接打開指定路線同車站）。

### 🔲 Phase 4（原生級極致打磨・選配）
1. **運輸署即時特別交通消息**（經 Worker 轉發 XML，封路／改道／八號風球停駛頂部橫額）。
2. **點對點轉乘路線規劃（P2P）**（加回第 5 分頁 `規劃`）。
3. **Service Worker 離線快取**（過隧道／地底斷網照樣查站同車費）＋ **落車前 GPS 震動提醒**。

---

## 7. 開發與驗證指引

* **驗證 `index.html` JS 語法**：用 `node --check`（Linux/Remote Agent）或 macOS `jsc` 抽出 `<script>` 區塊做語法檢查。
* **驗證 `build_hkbus.py`**：`python3 -m py_compile scripts/build_hkbus.py`；全量建置 `python3 scripts/build_hkbus.py --out-dir data`。
* **本地預覽**：`python3 -m http.server 8765` → 開 `http://localhost:8765`。
* **部署**：Commit 並 `git push origin main`，GitHub Actions 會自動部署到 GitHub Pages 並更新 `version.json` 觸發 App 頂部溫和更新橫額。
