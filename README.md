# Canblixe: web app you can export

`www/` is the whole game as a normal website: one `index.html` with the font, logo, art and code inside it, plus a manifest, icons and `config.js`. It makes no outside requests, so it keeps working when a "website to app" service wraps it.

Multiplayer, accounts, unique usernames and the verified Canblixe check live on a small server (`server/server.js`, Node 18+, nothing to install). The game finds it by itself when you open the game from the server's own address, or from the address in `www/config.js`, or from the address typed in the app (sign-up screen, "Server settings"). Without a server the game still opens and you play solo.

## Step by step (recommended: GitHub + Render, no installs)

Button names on these sites change now and then, so treat the labels as a guide.

1. **GitHub:** make a free account, create a new repository, and upload everything in this folder (the `server`, `www` and `android` folders, `Dockerfile`, `README.md` and the hidden `.github` folder). If `.github` does not upload, choose Add file, Create new file, type `.github/workflows/build-apk.yml` as the name, and paste in the contents of that file from this zip.
2. **Server on Render:** make a free account, choose New, Web Service, connect your GitHub repository, pick **Docker** as the language, pick the Free instance, and deploy. When it is live you get an address like `https://canblixe-xxxx.onrender.com`. Open it in a browser: the game loads from there. **Sign up as Canblixe first** if you want the verified check.
3. **APK:** in your GitHub repository open Settings, Secrets and variables, Actions, Variables, and add `CANBLIXE_SERVER` with the value `wss://canblixe-xxxx.onrender.com` (same address, `wss://` instead of `https://`). Open the Actions tab, run "Build Canblixe APK", and download the file it makes (a zip containing `app-debug.apk`).
4. **Or use a website-to-app service instead of step 3:** give it the `https://...onrender.com` address. Nothing else to set.

Render's free plan sleeps after 15 minutes without traffic, takes about a minute to wake up, and erases the server's files each time it sleeps or restarts. Canblixe copes with both: an app that opens while the server is still waking plays solo and reloads itself when the server is back, and every device quietly restores its own account after a wipe. The catch is that after a wipe the first device to reconnect gets its name back, so the verified Canblixe name is only safe once its owner has reconnected. A paid Render instance with a persistent disk (mount it on `/data`) avoids all of this.

## The easiest way to export (one address for everything)

1. Run the server somewhere that is reachable from the internet over https (see "Hosting"). It serves the game and the multiplayer on the same address, for example `https://canblixe.example.com`.
2. Open that address in a browser and check it works.
3. Give that address to the website-to-app service you like. Nothing else to set up: the exported app connects back to the same address.

Players on the exported app, on the website and on the Android project below all share the same accounts and worlds.

## Exporting from a ZIP instead of an address

Some services take a zip. Upload the **contents** of `www/` (so `index.html` is at the top of the zip). Before you do, open `www/config.js` and set `window.CANBLIXE_SERVER = "wss://your-server"`. If you forget, players can type the address on the sign-up screen once.

If a service needs a web address but cannot run a server, put `www/` on any free static host (Netlify Drop, GitHub Pages, Cloudflare Pages) with the server address in `config.js`, and run the server somewhere else.

## Hosting the server

    node server/server.js          # listens on port 8080, saves accounts in server/data/db.json

* **Your own computer plus a free tunnel** (Cloudflare Tunnel or ngrok: `cloudflared tunnel --url http://localhost:8080`). You get an https address. The computer has to stay on.
* **Always on:** any host that runs Node or Docker (`Dockerfile` included, mount a volume on `/data`). Free plans that erase their disk on restart are still usable: every device keeps a copy of its own profile and quietly puts it back, first come first served. Keep a backup of `db.json` anyway.
* Use `wss://` (https) on the internet. Phones and wrappers on https pages refuse plain `ws://`. Settings: `PORT`, `DATA_DIR`, `MAX_PER_IP` (raise it if many players share one network), `MAX_CONN`.

## What works inside an exported app

* Back button: closes panels, opens the pause menu in a game, goes Home from other tabs, and exits from Home.
* Account: tied to a key kept in the app and in a cookie. If a service wipes the app's storage, the key can still come back from the other copy. Save it anyway: More, "Server and account key". Paste it on another phone to move the account.
* Fullscreen, sound, touch controls and the 2016 look all run inside the page itself.
* Not guaranteed: some services open the page in a browser tab (with an address bar) or block microphone and file access. Neither is needed by the game.

## Android project (optional, real APK)

`android/` is a ready Gradle project that bundles `www/` in a WebView, and `.github/workflows/build-apk.yml` builds it on GitHub. Upload this folder to a GitHub repository, add a repository variable `CANBLIXE_SERVER` (your `wss://` address), run the "Build Canblixe APK" action, and download `app-debug.apk`. Or open `android/` in Android Studio and choose Build APK.

## Limits

* Rooms hold up to 100 people; the server up to 800 connections.
* Murder Mystery roles are secret only in the friendly sense (the host sends each player theirs). Someone who tampers with the app could peek.
* Anyone with the server address can connect. Share it with friends.
