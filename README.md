# YT4All Pro v2 (yt4all.online) — Beginner Deployment & HilltopAds Guide

## 1. Go Live First (Required Before Adding Ads)
1. Unzip this file (`yt4all-pro-v2.zip`).
2. Create a free GitHub repository (e.g., `yt4all`) and upload:
   - `app.py`
   - `requirements.txt`
   - `render.yaml`
   - `public/index.html`
   - `public/manifest.json`
   - `public/sw.js`
3. Go to https://render.com -> Sign in with GitHub -> **New + -> Blueprint** -> select your `yt4all` repository -> **Apply**.
4. In Render -> **Settings -> Custom Domains** -> Add `yt4all.online`.
5. In Hostinger -> **Domains -> yt4all.online -> DNS / Nameservers** -> Add the **A** record (`@`) and **CNAME** record (`www`) shown by Render, and delete any conflicting `AAAA` record for `@`.
6. Wait a few minutes until `https://yt4all.online` opens in your browser.

## 2. Connect HilltopAds to Earn Money
1. Sign up as a Publisher at https://hilltopads.com.
2. Go to **Manage Site & Zones -> Add Site** -> enter `yt4all.online` -> choose **Mainstream**.
3. Choose **Verification using Meta Tag** -> copy the `<meta ...>` tag.
4. Open `public/index.html` in GitHub (tap the pencil icon to edit), paste the `<meta>` tag under **STEP A** inside `<head>`, and tap **Commit changes** (Render auto-updates in ~2 minutes).
5. Return to HilltopAds and click **Verify Site** (approval takes up to 24 hours).

## 3. Add Your HilltopAds Codes in `public/index.html`
Once verified, create Ad Zones in HilltopAds and paste them into `public/index.html` on GitHub:
- **DirectLink (Easiest for 4K/8K Unlock):** Create a DirectLink in HilltopAds, copy the URL, and paste it into `directAdUrl: "YOUR_LINK_HERE"` under **STEP D**.
- **Video VAST (Playable Video Ads in 4K/8K Modal):** Create a Video VAST zone, copy the VAST URL, and paste it into `vastTagUrl: "YOUR_VAST_URL"` under **STEP D**.
- **Video Slider / In-Page Push / MultiTag:** Copy the `<script>` tag and paste it under **STEP E** right above `</body>`.
- **Banner (300x250 / 300x100):** Paste the banner code under **STEP B** or **STEP C**.
