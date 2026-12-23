# HKBus — 香港實時巴士 PWA

零廣告、零帳號、秒開即用嘅香港實時巴士 PWA，沿用 UKBus 順手嘅 UX/UI 設計語言與零成本靜態架構，100% 接入香港政府 `data.gov.hk` 官方實時 API 及 CSDI 空間數據。

## 功能特色（Phase 1）
- **營運商覆蓋**：九巴 (KMB)、龍運 (LWB)、城巴 (CTB)，並自動偵測及合併 **聯營線**（如 `104`、`112`、`681`、`968`），並行拉取兩邊官方實時 ETA 按到站時間排序，每班顯示 `九巴`／`龍運`／`城巴` 迷你標籤。
- **CSDI 真實道路軌跡**：透過香港政府 CSDI WFS (`FB_ROUTE_LINE`) 繪製貼齊真實馬路轉彎嘅路線，並於單線「預算落車」模式精準高亮上車至落車路段。
- **智能反灰 Numpad ＋ 🔤 文字搜尋切換**：$O(1)$ Trie 反灰鍵盤單手秒搵路線；按 `🔤 文字` 可直接以中／英文搜尋地點、商場或途經車站（如 `機場`、`旺角`、`紅隧`）。
- **附近電子站牌（嚴格 GPS 模式）**：開啟 GPS 後掃描身邊 `300m` / `500m` / `800m` 內巴士站，優先以九巴 `stop-eta` 整批 API 配合城巴併發池及可視區懶載入顯示實時倒數。
- **同站其他路線彈窗（🚏）**：一撳即睇該站及 50 米內相鄰站柱全部經過路線嘅即時到站。
- **班次表與分段收費（🗓️）**：對接運輸署 GTFS 自動顯示逐站分段車費、八達通雙向分段提示、平日／星期六／星期日及公眾假期班距（自動對照香港紅日日曆）。
- **原生 PWA 質感**：7 套全介面配色主題、淺／深色跟隨系統、iOS Safe Area、Pull-to-Refresh 下拉更新、左滑刪除收藏、無干擾 `version.json` 更新橫額。

## 本機開發與預覽

1. 建置香港最新靜態巴士資料庫（免安裝任何第三方 Python 套件，約 1–2 分鐘）：
   ```bash
   python3 scripts/build_hkbus.py --out-dir data
   ```
2. 啟動本地靜態伺服器預覽：
   ```bash
   python3 -m http.server 8765
   ```
   然後開啟 `http://localhost:8765`。

## 推送至全新 GitHub Repository 並啟用 GitHub Pages

```bash
git init
git add .
git commit -m "Initial HKBus Phase 1 PWA"
git branch -M main
git remote add origin https://github.com/<你的用戶名>/hkbus-pwa.git
git push -u origin main
```

推上 GitHub 後，前往 Repo 的 **Settings → Pages → Build and deployment → Source** 揀選 **GitHub Actions**，即會自動建置並於每日香港時間凌晨 `04:30` 自動同步最新香港巴士路線、車費及 CSDI 軌跡。
