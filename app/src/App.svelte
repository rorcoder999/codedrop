<script lang="ts">
  import { onMount } from "svelte";
  import { invoke } from "@tauri-apps/api/core";
  import { listen } from "@tauri-apps/api/event";
  import { getCurrentWebview } from "@tauri-apps/api/webview";
  import { open } from "@tauri-apps/plugin-dialog";
  import { writeText, readText } from "@tauri-apps/plugin-clipboard-manager";
  import { qrToSvg } from "./lib/qr";
  import type {
    HistoryEntry,
    OfferDto,
    PeerDto,
    PendingSharedDto,
    SelectedItemDto,
    Settings,
    UiEvent,
    WebShareEvent,
    WebShareInfo,
  } from "./lib/types";
  import {
    formatBytes,
    formatCountdown,
    formatEta,
    formatSpeed,
    formatTimeAgo,
  } from "./lib/format";

  const APP_VERSION = "0.2.0";

  type Tab = "send" | "receive" | "history" | "settings";

  let tab = $state<Tab>("send");
  let platform = $state("windows");
  let publicNetwork = $state(false);
  let nearbyError = $state<string | null>(null);
  let toast = $state<string | null>(null);
  let toastTimer: ReturnType<typeof setTimeout> | null = null;

  // Settings & History
  let settings = $state<Settings>({
    deviceName: "CodeDrop",
    downloadDir: "",
    serverUrl: "",
    relayUrl: "",
    theme: "system",
    nearbyVisible: true,
    trustedFingerprints: [],
  });
  let history = $state<HistoryEntry[]>([]);
  let updateAvailable = $state<string | null>(null);
  let receivedTexts = $state<{ id: number; title: string; text: string; sender: string }[]>([]);
  let nextTextId = 1;

  // Send state
  let selected = $state<SelectedItemDto[]>([]);
  let isDragging = $state(false);
  let peers = $state<PeerDto[]>([]);
  let refreshing = $state(false);

  // Text composer modal
  let showTextModal = $state(false);
  let textTitle = $state("");
  let textBody = $state("");

  // In-app Browser Share via Link (self-contained HTTP/HTTPS server)
  let webSharePublic = $state(true);
  let webShareEncrypted = $state(false);
  let webSharePin = $state("");
  let webShareLimit = $state("5"); // "" or "0" = unlimited
  let webShareExpiryMins = $state("30"); // "0" = no limit
  let webShareAllowUpload = $state(false);
  let webShareStarting = $state(false);
  let webShare = $state<WebShareInfo | null>(null);
  const webShareQr = $derived(webShare ? qrToSvg(webShare.url) : "");

  // Code waiting state
  let multiReceiver = $state(true);
  let waitingCode = $state<{ display: string; link: string } | null>(null);
  const codeQr = $derived(
    waitingCode
      ? qrToSvg(
          waitingCode.display.length <= 16
            ? `codedrop://receive?code=${waitingCode.display.replace(/\s+/g, "")}`
            : waitingCode.link
        )
      : ""
  );
  let codeExpiresIn = $state(600);
  let expiryInterval: ReturnType<typeof setInterval> | null = null;

  // Receive state
  let codeInput = $state("");
  let connectingReceive = $state(false);
  let pendingOffer = $state<OfferDto | null>(null);

  // Active transfer state
  let transferExpanded = $state(true);
  let transfer = $state<{
    active: boolean;
    direction: "send" | "receive";
    mode: "code" | "nearby";
    multi: boolean;
    activeReceivers: number;
    completedReceivers: number;
    done: number;
    total: number;
    bytesPerSec: number;
    pathKind: "direct" | "relay" | "nearby" | "reconnecting" | "connecting";
    finishedFiles: string[];
    failedFiles: { path: string; reason: string }[];
    status: "running" | "done" | "error" | "cancelled" | "declined";
    message: string;
  } | null>(null);

  const selectedTotalSize = $derived(selected.reduce((a, b) => a + b.size, 0));
  const progressPct = $derived(
    transfer && transfer.total > 0
      ? Math.min(100, Math.round((transfer.done / transfer.total) * 100))
      : transfer?.status === "done"
        ? 100
        : 0
  );

  function switchTab(next: Tab) {
    tab = next;
    if (transfer) transferExpanded = false;
    if (next === "history") refreshHistory();
  }

  function showToast(msg: string) {
    toast = msg;
    if (toastTimer) clearTimeout(toastTimer);
    toastTimer = setTimeout(() => {
      toast = null;
    }, 3600);
  }

  function applyTheme(t: string) {
    document.documentElement.setAttribute("data-theme", t || "system");
  }

  function startCountdown() {
    stopCountdown();
    codeExpiresIn = 600;
    expiryInterval = setInterval(() => {
      if (codeExpiresIn > 0) codeExpiresIn -= 1;
    }, 1000);
  }

  function stopCountdown() {
    if (expiryInterval) {
      clearInterval(expiryInterval);
      expiryInterval = null;
    }
  }

  async function refreshHistory() {
    try {
      history = await invoke<HistoryEntry[]>("get_history");
    } catch {
      // ignore
    }
  }

  async function addPaths(rawPaths: string[]) {
    if (!rawPaths.length) return;
    const existing = new Set(selected.map((s) => s.path));
    const unique = rawPaths.filter((p) => !existing.has(p));
    if (!unique.length) return;
    try {
      const items = await invoke<SelectedItemDto[]>("inspect_selection", { paths: unique });
      selected = [...selected, ...items];
    } catch (e) {
      showToast(String(e));
    }
  }

  async function pickFiles() {
    try {
      const res = await open({ multiple: true, directory: false });
      if (!res) return;
      const list = Array.isArray(res) ? res : [res];
      await addPaths(list);
    } catch (e) {
      showToast(String(e));
    }
  }

  async function pickFolder() {
    try {
      const res = await open({ multiple: false, directory: true });
      if (!res) return;
      const list = Array.isArray(res) ? res : [res];
      await addPaths(list);
    } catch (e) {
      showToast(String(e));
    }
  }

  function removeSelected(path: string) {
    selected = selected.filter((s) => s.path !== path);
  }

  async function pasteClipboardToText() {
    try {
      const clip = await readText();
      if (clip) textBody = clip;
    } catch {
      showToast("Could not read clipboard");
    }
  }

  async function addTextItem() {
    if (!textBody.trim()) {
      showToast("Enter some text first.");
      return;
    }
    try {
      const item = await invoke<SelectedItemDto>("stage_text_item", {
        title: textTitle,
        text: textBody,
      });
      selected = [...selected, item];
      textTitle = "";
      textBody = "";
      showTextModal = false;
      showToast("Text added");
    } catch (e) {
      showToast(String(e));
    }
  }

  async function shareClipboardDirect() {
    try {
      const clip = await readText();
      if (!clip || !clip.trim()) {
        showToast("Clipboard is empty.");
        return;
      }
      const item = await invoke<SelectedItemDto>("stage_text_item", {
        title: "clipboard",
        text: clip,
      });
      selected = [...selected, item];
      showToast("Clipboard added — pick a device, code, or link");
    } catch {
      showToast("Could not read clipboard");
    }
  }

  async function copyReceivedText(text: string) {
    try {
      await writeText(text);
      showToast("Copied to clipboard!");
    } catch {
      showToast("Could not copy text");
    }
  }

  async function saveReceivedText(note: { id: number; title: string; text: string }) {
    try {
      const saved = await invoke<string>("save_text_note", {
        title: note.title,
        text: note.text,
      });
      showToast(platform === "android" ? `Saved ${saved} to Downloads/CodeDrop` : `Saved ${saved}`);
      receivedTexts = receivedTexts.filter((n) => n.id !== note.id);
    } catch (e) {
      showToast(String(e));
    }
  }

  function dismissReceivedText(id: number) {
    receivedTexts = receivedTexts.filter((n) => n.id !== id);
  }

  async function toggleTrust(fp: string, ev?: Event) {
    ev?.stopPropagation();
    if (!fp) return;
    try {
      const updated = await invoke<string[]>("toggle_trusted_device", { fingerprint: fp });
      settings = { ...settings, trustedFingerprints: updated };
      showToast(updated.includes(fp) ? "Device pinned (auto-accept on)" : "Device unpinned");
    } catch (e) {
      showToast(String(e));
    }
  }

  async function trustAndAcceptOffer() {
    if (!pendingOffer) return;
    const fp = pendingOffer.fingerprint;
    if (fp && !settings.trustedFingerprints.includes(fp)) {
      await toggleTrust(fp);
    }
    await acceptOffer();
  }

  async function consumePendingShared() {
    try {
      const shared = await invoke<PendingSharedDto>("take_pending_shared");
      if (shared.paths && shared.paths.length > 0) {
        tab = "send";
        await addPaths(shared.paths);
        showToast(`Added ${shared.paths.length} shared item(s)`);
      }
      if (shared.text && shared.text.trim()) {
        tab = "send";
        const item = await invoke<SelectedItemDto>("stage_text_item", {
          title: "shared",
          text: shared.text,
        });
        selected = [...selected, item];
        showToast("Shared text ready to send");
      }
    } catch {
      // ignore
    }
  }

  function isNewerVersion(latestTag: string, current: string): boolean {
    const a = latestTag.replace(/^v/i, "").split(".").map((n) => parseInt(n, 10) || 0);
    const b = current.replace(/^v/i, "").split(".").map((n) => parseInt(n, 10) || 0);
    for (let i = 0; i < Math.max(a.length, b.length); i++) {
      const av = a[i] || 0;
      const bv = b[i] || 0;
      if (av > bv) return true;
      if (av < bv) return false;
    }
    return false;
  }

  async function startWebShare() {
    if (!selected.length) {
      showToast("Choose files or add text first.");
      return;
    }
    webShareStarting = true;
    try {
      const limitNum = parseInt(webShareLimit.trim(), 10);
      const maxDownloads = Number.isFinite(limitNum) && limitNum > 0 ? limitNum : null;
      const mins = parseInt(webShareExpiryMins, 10);
      const expiresInSecs = Number.isFinite(mins) && mins > 0 ? mins * 60 : null;
      webShare = await invoke<WebShareInfo>("web_share_start", {
        paths: selected.map((s) => s.path),
        publicInternet: webSharePublic,
        encrypted: webShareEncrypted,
        pin: webShareEncrypted && webSharePin.trim() ? webSharePin.trim() : null,
        maxDownloads,
        expiresInSecs,
        allowUpload: webShareAllowUpload,
      });
      showToast(webSharePublic ? "Public internet link is live!" : "Local Wi-Fi link is live!");
    } catch (e) {
      showToast(String(e));
    } finally {
      webShareStarting = false;
    }
  }

  async function stopWebShare() {
    try {
      await invoke("web_share_stop");
    } catch {}
    webShare = null;
    showToast("Share link stopped");
  }

  async function copyOrShareWebUrl() {
    if (!webShare) return;
    if (platform === "android" && navigator.share) {
      try {
        await navigator.share({
          title: "CodeDrop",
          text: webShare.pin
            ? `Download my files (PIN: ${webShare.pin})`
            : "Download my files via CodeDrop",
          url: webShare.url,
        });
        return;
      } catch {}
    }
    await writeText(webShare.url);
    showToast("Browser link copied");
  }

  async function refreshNearby() {
    refreshing = true;
    try {
      await invoke("nearby_refresh");
      nearbyError = await invoke<string | null>("get_nearby_error");
      peers = await invoke<PeerDto[]>("nearby_devices");
    } catch (e) {
      nearbyError = String(e);
      showToast(String(e));
    } finally {
      setTimeout(() => (refreshing = false), 800);
    }
  }

  async function sendToPeer(peer: PeerDto) {
    if (!selected.length) {
      showToast("Choose files to send first.");
      return;
    }
    transferExpanded = true;
    transfer = {
      active: true,
      direction: "send",
      mode: "nearby",
      multi: false,
      activeReceivers: 0,
      completedReceivers: 0,
      done: 0,
      total: selectedTotalSize,
      bytesPerSec: 0,
      pathKind: "nearby",
      finishedFiles: [],
      failedFiles: [],
      status: "running",
      message: `Waiting for ${peer.alias} to accept…`,
    };
    try {
      await invoke("nearby_send", {
        fingerprint: peer.fingerprint,
        paths: selected.map((s) => s.path),
      });
    } catch (e) {
      transfer = null;
      showToast(String(e));
    }
  }

  async function startCodeSend() {
    if (!selected.length) {
      showToast("Choose files to send first.");
      return;
    }
    waitingCode = null;
    transferExpanded = true;
    transfer = {
      active: true,
      direction: "send",
      mode: "code",
      multi: multiReceiver,
      activeReceivers: 0,
      completedReceivers: 0,
      done: 0,
      total: selectedTotalSize,
      bytesPerSec: 0,
      pathKind: "connecting",
      finishedFiles: [],
      failedFiles: [],
      status: "running",
      message: "Getting a code…",
    };
    try {
      await invoke("code_start_send", {
        paths: selected.map((s) => s.path),
        multi: multiReceiver,
      });
    } catch (e) {
      transfer = null;
      showToast(String(e));
    }
  }

  async function keepWaiting() {
    try {
      await invoke("code_keep_waiting");
      startCountdown();
      showToast("Extended wait time");
    } catch (e) {
      showToast(String(e));
    }
  }

  async function copyCode() {
    if (!waitingCode) return;
    await writeText(waitingCode.display);
    showToast("Code copied");
  }

  async function copyOrShareLink() {
    if (!waitingCode) return;
    if (platform === "android" && navigator.share) {
      try {
        await navigator.share({
          title: "CodeDrop",
          text: `Receive my files on CodeDrop (code ${waitingCode.display})`,
          url: waitingCode.link,
        });
        return;
      } catch {
        // fallback to clipboard
      }
    }
    await writeText(waitingCode.link);
    showToast("Link copied");
  }

  async function startCodeReceive() {
    const trimmed = codeInput.trim();
    if (!trimmed) {
      showToast("Enter an 8-digit code or paste a link.");
      return;
    }
    if (connectingReceive) return;
    connectingReceive = true;
    try {
      const offer = await invoke<OfferDto>("code_receive", { input: trimmed });
      pendingOffer = offer;
      codeInput = "";
    } catch (e) {
      showToast(String(e));
    } finally {
      connectingReceive = false;
    }
  }

  async function acceptOffer() {
    if (!pendingOffer) return;
    const offer = pendingOffer;
    pendingOffer = null;
    transferExpanded = true;
    transfer = {
      active: true,
      direction: "receive",
      mode: offer.mode,
      multi: false,
      activeReceivers: 0,
      completedReceivers: 0,
      done: 0,
      total: offer.totalSize,
      bytesPerSec: 0,
      pathKind: offer.mode === "nearby" ? "nearby" : "connecting",
      finishedFiles: [],
      failedFiles: [],
      status: "running",
      message: `Receiving from ${offer.senderName}…`,
    };
    try {
      if (offer.mode === "nearby") {
        await invoke("nearby_accept");
      } else {
        await invoke("code_accept");
      }
    } catch (e) {
      transfer = null;
      showToast(String(e));
    }
  }

  async function declineOffer() {
    if (!pendingOffer) return;
    const mode = pendingOffer.mode;
    pendingOffer = null;
    try {
      if (mode === "nearby") {
        await invoke("nearby_decline");
      } else {
        await invoke("code_decline");
      }
    } catch {
      // ignore
    }
  }

  async function cancelActive() {
    try {
      await invoke("cancel_transfer");
    } catch {
      // ignore
    }
    stopCountdown();
    waitingCode = null;
  }

  function dismissTransfer() {
    stopCountdown();
    waitingCode = null;
    transfer = null;
    refreshHistory();
  }

  async function openFolder() {
    try {
      await invoke("open_download_folder");
    } catch (e) {
      showToast(String(e));
    }
  }

  async function toggleNearbyVisible() {
    settings.nearbyVisible = !settings.nearbyVisible;
    await saveSettingsNow();
  }

  async function saveSettingsNow() {
    try {
      applyTheme(settings.theme);
      await invoke("save_settings", { settings });
      nearbyError = await invoke<string | null>("get_nearby_error");
      peers = await invoke<PeerDto[]>("nearby_devices");
      showToast("Settings saved");
    } catch (e) {
      showToast(String(e));
    }
  }

  async function pickDownloadDir() {
    try {
      const res = await open({ multiple: false, directory: true });
      if (typeof res === "string") {
        settings.downloadDir = res;
        await saveSettingsNow();
      }
    } catch (e) {
      showToast(String(e));
    }
  }

  async function clearUnfinished() {
    const count = await invoke<number>("clear_unfinished_downloads");
    showToast(count > 0 ? `Removed ${count} unfinished file(s)` : "No unfinished downloads found");
  }

  async function clearHistoryList() {
    await invoke("clear_history");
    history = [];
    showToast("History cleared");
  }

  function handleUiEvent(ev: UiEvent) {
    switch (ev.kind) {
      case "status":
        if (transfer) transfer.message = ev.message;
        break;
      case "code":
        waitingCode = { display: ev.display, link: ev.link };
        startCountdown();
        if (transfer) transfer.message = "Waiting for receiver…";
        break;
      case "peerJoined":
        if (transfer && !transfer.multi) {
          stopCountdown();
          waitingCode = null;
          transfer.message = "Peer joined — connecting…";
        }
        break;
      case "receivers":
        if (transfer) {
          transfer.activeReceivers = ev.active;
          transfer.completedReceivers = ev.completed;
        }
        break;
      case "path":
        if (transfer) {
          transfer.pathKind = ev.path === "relay" ? "relay" : "direct";
          transfer.message = "Transferring…";
        }
        break;
      case "nearby":
        if (transfer) {
          transfer.pathKind = "nearby";
          transfer.message = "Transferring over Wi-Fi…";
        }
        break;
      case "progress":
        if (transfer) {
          transfer.done = ev.done;
          transfer.total = ev.total;
          transfer.bytesPerSec = ev.bytesPerSec;
          transfer.message = "Transferring…";
        }
        break;
      case "fileFinished":
        if (transfer) {
          transfer.finishedFiles = [...transfer.finishedFiles, ev.path];
        }
        break;
      case "fileFailed":
        if (transfer) {
          transfer.failedFiles = [...transfer.failedFiles, { path: ev.path, reason: ev.reason }];
        }
        break;
      case "textReceived":
        receivedTexts = [
          { id: nextTextId++, title: ev.title, text: ev.text, sender: ev.sender },
          ...receivedTexts,
        ];
        showToast(`Text received from ${ev.sender}`);
        break;
      case "reconnecting":
        if (transfer) {
          transfer.pathKind = "reconnecting";
          transfer.message = "Connection lost — reconnecting…";
        }
        break;
      case "finished":
        stopCountdown();
        waitingCode = null;
        if (transfer) {
          transfer.active = false;
          if (transfer.finishedFiles.length === 0 && transfer.failedFiles.length > 0) {
            transfer.status = "error";
            transfer.message = "Transfer failed";
          } else if (transfer.failedFiles.length > 0) {
            transfer.status = "done";
            transfer.message = `Done with ${transfer.failedFiles.length} skipped/failed`;
          } else {
            transfer.status = "done";
            transfer.done = transfer.total;
            transfer.message =
              transfer.direction === "receive" && platform === "android"
                ? "Saved to Downloads/CodeDrop!"
                : "Transfer complete!";
          }
        }
        refreshHistory();
        break;
      case "declined":
        stopCountdown();
        waitingCode = null;
        if (transfer) {
          transfer.active = false;
          transfer.status = "declined";
          transfer.message = "The other person declined the files.";
        }
        refreshHistory();
        break;
      case "cancelled":
        stopCountdown();
        waitingCode = null;
        if (transfer) {
          transfer.active = false;
          transfer.status = "cancelled";
          transfer.message = "Transfer cancelled.";
        }
        refreshHistory();
        break;
      case "error":
        stopCountdown();
        waitingCode = null;
        if (transfer) {
          transfer.active = false;
          transfer.status = "error";
          transfer.message = ev.message;
        } else {
          showToast(ev.message);
        }
        refreshHistory();
        break;
    }
  }

  onMount(() => {
    let unlistenFns: (() => void)[] = [];

    (async () => {
      platform = await invoke<string>("get_platform");
      settings = await invoke<Settings>("get_settings");
      applyTheme(settings.theme);
      history = await invoke<HistoryEntry[]>("get_history");
      peers = await invoke<PeerDto[]>("nearby_devices");
      nearbyError = await invoke<string | null>("get_nearby_error");
      webShare = await invoke<WebShareInfo | null>("web_share_status");
      if (platform === "windows") {
        publicNetwork = await invoke<boolean>("check_public_network");
      }

      unlistenFns.push(
        await listen<UiEvent>("transfer-event", (e) => handleUiEvent(e.payload)),
        await listen<WebShareEvent>("web-share-event", (e) => {
          if (e.payload.kind === "updated" && webShare) {
            webShare = { ...webShare, downloads: e.payload.downloads };
          } else if (e.payload.kind === "uploaded") {
            showToast(
              platform === "android"
                ? `Uploaded ${e.payload.filename} to Downloads/CodeDrop`
                : `Uploaded ${e.payload.filename}`
            );
            refreshHistory();
          } else if (e.payload.kind === "ended") {
            webShare = null;
            showToast(e.payload.reason);
          }
        }),
        await listen<PeerDto[]>("nearby-devices", (e) => {
          peers = e.payload;
        }),
        await listen<string | null>("nearby-error", (e) => {
          nearbyError = e.payload;
        }),
        await listen<OfferDto>("incoming-offer", (e) => {
          pendingOffer = e.payload;
        }),
        await listen<OfferDto>("nearby-auto-accepted", (e) => {
          const offer = e.payload;
          transferExpanded = true;
          transfer = {
            active: true,
            direction: "receive",
            mode: "nearby",
            multi: false,
            activeReceivers: 0,
            completedReceivers: 0,
            done: 0,
            total: offer.totalSize,
            bytesPerSec: 0,
            pathKind: "nearby",
            finishedFiles: [],
            failedFiles: [],
            status: "running",
            message: `Auto-receiving from trusted ${offer.senderName}…`,
          };
        }),
        await listen<void>("incoming-share", () => {
          consumePendingShared();
        }),
        await listen<string>("deep-link-code", (e) => {
          codeInput = e.payload;
          tab = "receive";
          startCodeReceive();
        })
      );

      // Consume any cold-start deep link or shared files/text
      const pendingCode = await invoke<string | null>("take_pending_deep_link");
      if (pendingCode) {
        codeInput = pendingCode;
        tab = "receive";
        startCodeReceive();
      }
      await consumePendingShared();

      const onFocus = () => {
        consumePendingShared();
      };
      window.addEventListener("focus", onFocus);
      unlistenFns.push(() => window.removeEventListener("focus", onFocus));

      // Non-blocking GitHub release update check
      setTimeout(async () => {
        try {
          const r = await fetch("https://api.github.com/repos/rorcoder999/codedrop/releases/latest", {
            headers: { Accept: "application/vnd.github+json" },
          });
          if (r.ok) {
            const data = await r.json();
            if (data?.tag_name && isNewerVersion(data.tag_name, APP_VERSION)) {
              updateAvailable = data.tag_name;
            }
          }
        } catch {
          // offline / rate-limited — ignore quietly
        }
      }, 3000);

      // Desktop drag & drop
      if (platform !== "android") {
        try {
          const unDrop = await getCurrentWebview().onDragDropEvent((event) => {
            if (event.payload.type === "over") {
              isDragging = true;
            } else if (event.payload.type === "drop") {
              isDragging = false;
              tab = "send";
              addPaths(event.payload.paths);
            } else {
              isDragging = false;
            }
          });
          unlistenFns.push(unDrop);
        } catch {
          // ignore on unsupported platforms
        }
      }
    })();

    const poll = setInterval(async () => {
      if (settings.nearbyVisible && !transfer?.active) {
        try {
          peers = await invoke<PeerDto[]>("nearby_devices");
          nearbyError = await invoke<string | null>("get_nearby_error");
        } catch {
          // ignore
        }
      }
    }, 4000);

    return () => {
      clearInterval(poll);
      stopCountdown();
      unlistenFns.forEach((fn) => fn());
    };
  });
</script>

<div class="shell">
  <header class="topbar">
    <div class="brand">
      <div class="logo">⇄</div>
      <div>
        <div class="title">CodeDrop</div>
        <div class="subtitle">{settings.deviceName}</div>
      </div>
    </div>
    <nav class="tabs">
      <button class:active={tab === "send" && !(transfer && transferExpanded)} onclick={() => switchTab("send")}>Send</button>
      <button class:active={tab === "receive" && !(transfer && transferExpanded)} onclick={() => switchTab("receive")}>Receive</button>
      <button class:active={tab === "history" && !(transfer && transferExpanded)} onclick={() => switchTab("history")}>History</button>
      <button class:active={tab === "settings" && !(transfer && transferExpanded)} onclick={() => switchTab("settings")}>Settings</button>
    </nav>
  </header>

  <main class="content">
    {#if updateAvailable}
      <div class="banner update-banner row between gap">
        <span>New version <strong>{updateAvailable}</strong> is available!</span>
        <div class="row gap">
          <a class="link-btn" href="https://rorcoder999.github.io/codedrop/" target="_blank" rel="noopener">Download</a>
          <button class="icon-x" onclick={() => (updateAvailable = null)} aria-label="Dismiss update banner">✕</button>
        </div>
      </div>
    {/if}

    {#each receivedTexts as note (note.id)}
      <section class="card received-text-card">
        <div class="row between gap" style="margin-bottom: 8px;">
          <div>
            <div class="section-title" style="font-size: 14.5px;">📋 Text from {note.sender}</div>
            <div class="muted small">{note.title} · not saved to disk</div>
          </div>
          <button class="icon-x" onclick={() => dismissReceivedText(note.id)} aria-label="Dismiss text">✕</button>
        </div>
        <pre class="received-text-body">{note.text}</pre>
        <div class="row end gap wrap" style="margin-top: 10px;">
          <button class="btn secondary small" onclick={() => saveReceivedText(note)}>Save as .txt</button>
          <button class="btn primary small" onclick={() => copyReceivedText(note.text)}>Copy text</button>
        </div>
      </section>
    {/each}

    {#if publicNetwork && (tab === "send" || tab === "receive")}
      <div class="banner warn">
        Windows set your network to <strong>Public</strong>, which can block Nearby discovery. Switch it to <strong>Private</strong> in Windows Network Settings.
      </div>
    {/if}

    {#if transfer && transferExpanded}
      <section class="card transfer-card">
        {#if waitingCode}
          <div class="code-box">
            <div class="row between" style="width: 100%;">
              <span class="label">{transfer.multi ? "MULTI-USER CODE" : "ONE-TIME CODE"}</span>
              <button class="btn ghost small" onclick={() => (transferExpanded = false)}>Minimize</button>
            </div>
            {#if waitingCode.display.length > 16}
              <div class="url-pill" style="width: 100%;">{waitingCode.display}</div>
            {:else}
              <div class="big-code">{waitingCode.display}</div>
            {/if}
            {#if codeQr}
              <div class="qr-box" aria-label="QR code for this transfer">
                {@html codeQr}
              </div>
              <div class="muted small">Scan QR or enter the code above</div>
            {/if}
            {#if transfer.multi}
              <div class="badge direct">
                ● {transfer.activeReceivers} downloading · {transfer.completedReceivers} completed
              </div>
            {/if}
            <div class="row center gap wrap">
              <button class="btn primary" onclick={copyCode}>Copy code</button>
              <button class="btn secondary" onclick={copyOrShareLink}>
                {platform === "android" ? "Share link" : "Copy link"}
              </button>
            </div>
            <div class="muted small">
              Expires in {formatCountdown(codeExpiresIn)} · Keep CodeDrop open
            </div>
            <div class="row center gap wrap">
              <button class="btn ghost" onclick={keepWaiting}>Keep waiting</button>
              <button class="btn danger-ghost" onclick={cancelActive}>
                {transfer.multi ? "Stop sharing" : "Cancel"}
              </button>
            </div>
          </div>
        {:else}
          <div class="row between gap">
            <div class="section-title">
              {transfer.direction === "send" ? "Sending files" : "Receiving files"}
            </div>
            <div class="row gap">
              <span class="badge {transfer.pathKind}">
                {#if transfer.pathKind === "direct"}● Direct
                {:else if transfer.pathKind === "relay"}● Via relay
                {:else if transfer.pathKind === "nearby"}● Nearby Wi-Fi
                {:else if transfer.pathKind === "reconnecting"}● Reconnecting…
                {:else}● Connecting…{/if}
              </span>
              {#if transfer.active}
                <button class="btn ghost small" onclick={() => (transferExpanded = false)}>Hide</button>
              {/if}
            </div>
          </div>

          <div class="status-line">{transfer.message}</div>

          <div class="progress-track">
            <div
              class="progress-fill"
              class:err={transfer.status === "error"}
              style="width: {progressPct}%"
            ></div>
          </div>

          <div class="row between muted small">
            <span>{formatBytes(transfer.done)} / {formatBytes(transfer.total)} ({progressPct}%)</span>
            <span>
              {#if transfer.status === "running" && transfer.bytesPerSec > 0}
                {formatSpeed(transfer.bytesPerSec)} · {formatEta(transfer.done, transfer.total, transfer.bytesPerSec)}
              {/if}
            </span>
          </div>

          {#if transfer.finishedFiles.length > 0 || transfer.failedFiles.length > 0}
            <div class="file-log">
              {#each transfer.finishedFiles.slice(-6) as f}
                <div class="log-item ok">✓ {f}</div>
              {/each}
              {#each transfer.failedFiles as f}
                <div class="log-item err">✕ {f.path || "Transfer"}: {f.reason}</div>
              {/each}
            </div>
          {/if}

          <div class="row end gap" style="margin-top: 14px;">
            {#if transfer.active}
              <button class="btn danger" onclick={cancelActive}>Cancel</button>
            {:else}
              {#if transfer.direction === "receive" && transfer.status === "done" && platform !== "android"}
                <button class="btn secondary" onclick={openFolder}>Open folder</button>
              {/if}
              <button class="btn primary" onclick={dismissTransfer}>Done</button>
            {/if}
          </div>
        {/if}
      </section>
    {:else if tab === "send"}
      <section class="card dropzone" class:dragging={isDragging}>
        <div class="drop-icon">📁</div>
        <div class="drop-title">
          {platform === "android" ? "Choose files to send" : "Drop files or folders here"}
        </div>
        <div class="row center gap wrap">
          <button class="btn primary" onclick={pickFiles}>Files &amp; Media</button>
          {#if platform !== "android"}
            <button class="btn secondary" onclick={pickFolder}>Folder</button>
          {/if}
          <button class="btn secondary" onclick={() => (showTextModal = true)}>Text</button>
          <button class="btn secondary" onclick={shareClipboardDirect}>Clipboard</button>
        </div>

        {#if selected.length > 0}
          <div class="selected-list">
            <div class="row between small muted" style="margin-bottom: 6px;">
              <span>{selected.length} item{selected.length === 1 ? "" : "s"} · {formatBytes(selectedTotalSize)}</span>
              <button class="link-btn" onclick={() => (selected = [])}>Clear</button>
            </div>
            {#each selected as item}
              <div class="selected-row">
                <span class="ellipsis">{item.isDir ? "📂" : "📄"} {item.name}</span>
                <span class="muted small">{formatBytes(item.size)}</span>
                <button class="icon-x" onclick={() => removeSelected(item.path)}>✕</button>
              </div>
            {/each}
          </div>
        {/if}
      </section>

      <section class="card">
        <div class="row between gap">
          <div>
            <div class="section-title">Share via Link (Any Browser)</div>
            <div class="muted small">Direct HTTP/HTTPS from your device — no external server or app needed</div>
          </div>
        </div>

        {#if webShare}
          <div class="web-share-live">
            {#if webShareQr}
              <div class="qr-box" aria-label="QR code for browser link">
                {@html webShareQr}
              </div>
            {/if}
            <div class="url-pill">{webShare.url}</div>
            {#if webShare.publicInternet}
              <div class="muted small" style="text-align: center;">
                Same Wi-Fi: <span style="font-family: monospace;">{webShare.localUrl}</span>
              </div>
            {/if}
            {#if webShare.pin}
              <div class="row between small">
                <span class="muted">PIN</span>
                <strong style="letter-spacing: 2px; font-size: 15px;">{webShare.pin}</strong>
              </div>
            {/if}
            <div class="row between small muted">
              <span>
                {#if webShare.publicInternet}
                  🌍 Public HTTPS {webShare.pin ? "+ PIN" : ""}
                {:else if webShare.encrypted}
                  🔒 Local HTTPS + PIN
                {:else}
                  🌐 Local HTTP
                {/if}
              </span>
              <span>
                {webShare.downloads}{webShare.maxDownloads ? ` / ${webShare.maxDownloads}` : ""} downloaded
              </span>
            </div>
            <div class="row center gap wrap" style="margin-top: 6px;">
              <button class="btn primary" onclick={copyOrShareWebUrl}>
                {platform === "android" ? "Share link" : "Copy link"}
              </button>
              <button class="btn danger-ghost" onclick={stopWebShare}>Stop link</button>
            </div>
          </div>
        {:else}
          <div class="web-share-opts">
            <div class="row between">
              <div>
                <div class="small" style="font-weight: 600;">Public internet link</div>
                <div class="muted small">Works outside your Wi-Fi on any browser (4G/5G/other networks)</div>
              </div>
              <button
                class="toggle"
                class:on={webSharePublic}
                onclick={() => (webSharePublic = !webSharePublic)}
                aria-label="Toggle public internet link"
              >
                <span class="knob"></span>
              </button>
            </div>

            <div class="row between">
              <div>
                <div class="small" style="font-weight: 600;">
                  {webSharePublic ? "Protect link with PIN" : "Encrypt link (HTTPS + PIN)"}
                </div>
                <div class="muted small">
                  {webSharePublic
                    ? "Public links always use HTTPS; toggle to require a PIN"
                    : "Off = plain HTTP for instant open on local Wi-Fi"}
                </div>
              </div>
              <button
                class="toggle"
                class:on={webShareEncrypted}
                onclick={() => (webShareEncrypted = !webShareEncrypted)}
                aria-label="Toggle link encryption"
              >
                <span class="knob"></span>
              </button>
            </div>

            {#if webShareEncrypted}
              <div class="field">
                <label for="wsPin">Custom PIN (optional)</label>
                <input id="wsPin" type="text" placeholder="Auto 6-digit PIN if blank" bind:value={webSharePin} />
              </div>
            {/if}

            <div class="opt-grid">
              <div class="field">
                <label for="wsLimit">Download limit (0 = unlimited)</label>
                <input id="wsLimit" type="number" min="0" placeholder="5" bind:value={webShareLimit} />
              </div>
              <div class="field">
                <label for="wsExpiry">Expires after</label>
                <select id="wsExpiry" bind:value={webShareExpiryMins}>
                  <option value="10">10 minutes</option>
                  <option value="30">30 minutes</option>
                  <option value="60">1 hour</option>
                  <option value="0">No time limit</option>
                </select>
              </div>
            </div>

            <div class="row between">
              <div>
                <div class="small" style="font-weight: 600;">Allow browser to upload to me</div>
                <div class="muted small">Visitors can send files back from their browser</div>
              </div>
              <button
                class="toggle"
                class:on={webShareAllowUpload}
                onclick={() => (webShareAllowUpload = !webShareAllowUpload)}
                aria-label="Allow browser uploads"
              >
                <span class="knob"></span>
              </button>
            </div>

            <button
              class="btn primary"
              style="width: 100%;"
              disabled={selected.length === 0 || webShareStarting}
              onclick={startWebShare}
            >
              {webShareStarting ? "Starting link…" : "Create browser link"}
            </button>
          </div>
        {/if}
      </section>

      <section class="card">
        <div class="row between">
          <div>
            <div class="section-title">Far away (8-Digit Code)</div>
            <div class="muted small">Full-speed encrypted P2P over the internet — zero setup</div>
          </div>
          <button class="btn primary" disabled={selected.length === 0} onclick={startCodeSend}>
            Get a code
          </button>
        </div>
        <div class="row between" style="margin-top: 12px; padding-top: 10px; border-top: 1px solid var(--border);">
          <div>
            <div class="small" style="font-weight: 600;">Allow multiple receivers</div>
            <div class="muted small">Multiple people can use the same code at the same time</div>
          </div>
          <button
            class="toggle"
            class:on={multiReceiver}
            onclick={() => (multiReceiver = !multiReceiver)}
            aria-label="Allow multiple receivers"
          >
            <span class="knob"></span>
          </button>
        </div>
      </section>

      <section class="card">
        <div class="row between" style="margin-bottom: 10px;">
          <div>
            <div class="section-title">Nearby (Same Wi-Fi)</div>
            <div class="muted small">Works with CodeDrop &amp; LocalSend on trusted networks</div>
          </div>
          <button class="btn ghost small" onclick={refreshNearby} disabled={refreshing}>
            {refreshing ? "Scanning…" : "↻ Refresh"}
          </button>
        </div>

        {#if nearbyError}
          <div class="banner err-banner">
            <div>{nearbyError}</div>
            <button class="btn secondary small" style="margin-top: 8px;" onclick={refreshNearby}>Retry</button>
          </div>
        {:else if peers.length === 0}
          <div class="empty-state">No nearby devices found yet. Make sure both devices are on the same Wi-Fi.</div>
        {:else}
          <div class="peer-list">
            {#each peers as peer}
              <div class="peer-row-wrap">
                <button class="peer-row" style="flex: 1;" onclick={() => sendToPeer(peer)}>
                  <div class="peer-icon">{peer.deviceType === "mobile" ? "📱" : "💻"}</div>
                  <div class="peer-meta">
                    <div class="peer-name">{peer.alias}</div>
                    <div class="muted small">
                      {peer.deviceType} · {peer.ip}
                      {#if !peer.isCodedrop} · LocalSend{/if}
                    </div>
                  </div>
                  <span class="send-pill">Send</span>
                </button>
                <button
                  class="trust-btn"
                  class:trusted={settings.trustedFingerprints.includes(peer.fingerprint)}
                  onclick={(e) => toggleTrust(peer.fingerprint, e)}
                  title={settings.trustedFingerprints.includes(peer.fingerprint)
                    ? "Trusted (auto-accept enabled)"
                    : "Pin as trusted device (auto-accept)"}
                  aria-label="Toggle trusted device"
                >
                  {settings.trustedFingerprints.includes(peer.fingerprint) ? "★" : "☆"}
                </button>
              </div>
            {/each}
          </div>
        {/if}
      </section>
    {:else if tab === "receive"}
      <section class="card">
        <div class="section-title">Enter code or link</div>
        <div class="muted small" style="margin-bottom: 12px;">
          Enter the 8-digit code from the sender (e.g. <code>4829 1357</code>).
        </div>
        <div class="row gap">
          <input
            class="code-input"
            type="text"
            placeholder="4829 1357"
            bind:value={codeInput}
            onkeydown={(e) => e.key === "Enter" && startCodeReceive()}
          />
          <button class="btn primary" disabled={connectingReceive} onclick={startCodeReceive}>
            {connectingReceive ? "Connecting…" : "Receive"}
          </button>
        </div>
      </section>

      <section class="card">
        <div class="row between">
          <div>
            <div class="section-title">Visible nearby</div>
            <div class="muted small">
              Other devices on this Wi-Fi see you as <strong>{settings.deviceName}</strong>
            </div>
          </div>
          <button
            class="toggle"
            class:on={settings.nearbyVisible}
            onclick={toggleNearbyVisible}
            aria-label="Toggle nearby visibility"
          >
            <span class="knob"></span>
          </button>
        </div>
        {#if nearbyError}
          <div class="banner err-banner" style="margin-top: 10px;">{nearbyError}</div>
        {:else}
          <div class="muted small" style="margin-top: 10px;">
            Nearby uses your local network — use it on networks you trust.
          </div>
        {/if}
      </section>
    {:else if tab === "history"}
      <section class="card">
        <div class="row between" style="margin-bottom: 12px;">
          <div class="section-title">Recent transfers</div>
          {#if history.length > 0}
            <button class="link-btn" onclick={clearHistoryList}>Clear all</button>
          {/if}
        </div>
        {#if history.length === 0}
          <div class="empty-state">No transfers yet.</div>
        {:else}
          <div class="history-list">
            {#each history as h}
              <div class="history-row">
                <div class="hist-icon">{h.direction === "send" ? "↑" : "↓"}</div>
                <div class="hist-meta">
                  <div class="peer-name">
                    {h.direction === "send" ? "Sent to" : "Received from"} {h.peer}
                  </div>
                  <div class="muted small">
                    {h.fileCount} file{h.fileCount === 1 ? "" : "s"} · {formatBytes(h.totalBytes)} · {h.mode} · {formatTimeAgo(h.timestamp)}
                  </div>
                </div>
                <span class="status-pill {h.status}">{h.status}</span>
              </div>
            {/each}
          </div>
        {/if}
      </section>
    {:else if tab === "settings"}
      <section class="card settings-form">
        <div class="field">
          <label for="deviceName">Device name</label>
          <input id="deviceName" type="text" bind:value={settings.deviceName} />
        </div>

        <div class="field">
          <label for="downloadDir">Download folder</label>
          {#if platform === "android"}
            <input id="downloadDir" type="text" value="Downloads/CodeDrop" readonly />
            <div class="muted small">Files are saved automatically to your phone's Downloads/CodeDrop folder.</div>
          {:else}
            <div class="row gap">
              <input id="downloadDir" type="text" style="flex: 1;" bind:value={settings.downloadDir} />
              <button class="btn secondary" onclick={pickDownloadDir}>Browse</button>
            </div>
          {/if}
        </div>

        <div class="field">
          <label for="theme">Theme</label>
          <select id="theme" bind:value={settings.theme} onchange={() => applyTheme(settings.theme)}>
            <option value="system">System default</option>
            <option value="dark">Dark</option>
            <option value="black">Black (AMOLED)</option>
            <option value="light">Light</option>
          </select>
        </div>

        <div class="field">
          <label for="serverUrl">Custom server URL (optional — blank uses open-source ntfy.sh)</label>
          <input id="serverUrl" type="text" placeholder="Leave blank for zero-setup 8-digit codes" bind:value={settings.serverUrl} />
        </div>

        <div class="field">
          <label for="relayUrl">Custom relay URL (optional)</label>
          <input id="relayUrl" type="text" placeholder="Leave blank for default iroh relays" bind:value={settings.relayUrl} />
        </div>

        <div class="row between gap wrap" style="margin-top: 8px;">
          <button class="btn secondary" onclick={clearUnfinished}>Clear unfinished downloads</button>
          <button class="btn primary" onclick={saveSettingsNow}>Save settings</button>
        </div>
      </section>
    {/if}
  </main>

  {#if transfer && !transferExpanded}
    <button class="mini-bar" onclick={() => (transferExpanded = true)}>
      <div class="mini-progress" class:err={transfer.status === "error"} style="width: {waitingCode ? 100 : progressPct}%"></div>
      <div class="mini-body">
        <div class="mini-left">
          <div class="mini-title">
            {#if waitingCode}
              Code {waitingCode.display}
            {:else if transfer.direction === "send"}
              Sending · {progressPct}%
            {:else}
              Receiving · {progressPct}%
            {/if}
          </div>
          <div class="muted small ellipsis">
            {#if waitingCode && transfer.multi}
              {transfer.activeReceivers} downloading · {transfer.completedReceivers} completed
            {:else if transfer.status === "running" && transfer.bytesPerSec > 0}
              {formatSpeed(transfer.bytesPerSec)} · {formatEta(transfer.done, transfer.total, transfer.bytesPerSec)}
            {:else}
              {transfer.message}
            {/if}
          </div>
        </div>
        <span class="mini-pill">Show</span>
      </div>
    </button>
  {/if}

  {#if showTextModal}
    <div class="modal-backdrop">
      <div class="modal">
        <div class="row between" style="margin-bottom: 10px;">
          <div class="section-title">Send text or note</div>
          <button class="link-btn" onclick={pasteClipboardToText}>Paste clipboard</button>
        </div>
        <div class="field" style="margin-bottom: 10px;">
          <label for="txtTitle">File name (optional)</label>
          <input id="txtTitle" type="text" placeholder="message.txt" bind:value={textTitle} />
        </div>
        <div class="field" style="margin-bottom: 14px;">
          <label for="txtBody">Text</label>
          <textarea
            id="txtBody"
            rows="5"
            placeholder="Type or paste any text, link, or code…"
            bind:value={textBody}
          ></textarea>
        </div>
        <div class="row end gap">
          <button class="btn secondary" onclick={() => (showTextModal = false)}>Cancel</button>
          <button class="btn primary" onclick={addTextItem}>Add to send</button>
        </div>
      </div>
    </div>
  {/if}

  {#if pendingOffer}
    <div class="modal-backdrop">
      <div class="modal">
        <div class="section-title">
          {pendingOffer.senderName} wants to send {pendingOffer.files.length}
          file{pendingOffer.files.length === 1 ? "" : "s"} · {formatBytes(pendingOffer.totalSize)}
        </div>
        {#if pendingOffer.mode === "nearby" && !pendingOffer.isCodedrop}
          <div class="muted small" style="margin-top: 4px;">via LocalSend</div>
        {/if}
        <div class="offer-files">
          {#each pendingOffer.files.slice(0, 20) as f}
            <div class="row between small">
              <span class="ellipsis">{f.path}</span>
              <span class="muted">{formatBytes(f.size)}</span>
            </div>
          {/each}
          {#if pendingOffer.files.length > 20}
            <div class="muted small">…and {pendingOffer.files.length - 20} more</div>
          {/if}
        </div>
        <div class="row end gap wrap">
          <button class="btn secondary" onclick={declineOffer}>Decline</button>
          {#if pendingOffer.mode === "nearby" && pendingOffer.fingerprint}
            <button class="btn secondary" onclick={trustAndAcceptOffer}>Trust &amp; Accept</button>
          {/if}
          <button class="btn primary" onclick={acceptOffer}>Accept</button>
        </div>
      </div>
    </div>
  {/if}

  {#if toast}
    <div class="toast">{toast}</div>
  {/if}
</div>

<style>
  .shell {
    display: flex;
    flex-direction: column;
    height: 100%;
    padding-top: env(safe-area-inset-top);
    padding-bottom: env(safe-area-inset-bottom);
  }

  .topbar {
    display: flex;
    flex-direction: column;
    gap: 12px;
    padding: 14px 16px 10px;
    background: var(--surface);
    border-bottom: 1px solid var(--border);
  }

  .brand {
    display: flex;
    align-items: center;
    gap: 10px;
  }

  .logo {
    width: 34px;
    height: 34px;
    border-radius: 10px;
    background: linear-gradient(135deg, var(--accent), var(--accent-2));
    color: #fff;
    display: grid;
    place-items: center;
    font-weight: 700;
    font-size: 16px;
  }

  .title {
    font-weight: 700;
    font-size: 16px;
  }

  .subtitle {
    font-size: 12px;
    color: var(--muted);
  }

  .tabs {
    display: grid;
    grid-template-columns: repeat(4, 1fr);
    gap: 6px;
    background: var(--surface-2);
    padding: 4px;
    border-radius: 12px;
  }

  .tabs button {
    background: transparent;
    color: var(--muted);
    padding: 7px 6px;
    font-weight: 600;
    font-size: 13px;
    border-radius: 9px;
  }

  .tabs button.active {
    background: var(--surface);
    color: var(--text);
    box-shadow: 0 2px 6px rgba(0, 0, 0, 0.18);
  }

  .content {
    flex: 1;
    overflow-y: auto;
    overflow-x: hidden;
    padding: 12px 14px 24px;
    display: flex;
    flex-direction: column;
    gap: 12px;
    width: 100%;
    max-width: 560px;
    margin: 0 auto;
  }

  .card {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    padding: 15px;
    box-shadow: var(--shadow);
    min-width: 0;
  }

  .dropzone {
    text-align: center;
    border-style: dashed;
    border-width: 1.5px;
    display: flex;
    flex-direction: column;
    gap: 10px;
  }

  .dropzone.dragging {
    border-color: var(--accent);
    background: rgba(59, 130, 246, 0.08);
  }

  .drop-icon {
    font-size: 28px;
  }

  .drop-title {
    font-weight: 600;
  }

  .selected-list {
    margin-top: 8px;
    text-align: left;
    border-top: 1px solid var(--border);
    padding-top: 10px;
    max-height: 150px;
    overflow-y: auto;
  }

  .selected-row {
    display: flex;
    align-items: center;
    gap: 8px;
    padding: 4px 0;
  }

  .ellipsis {
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    flex: 1;
  }

  .icon-x {
    background: transparent;
    color: var(--muted);
    padding: 2px 6px;
  }

  .section-title {
    font-weight: 700;
    font-size: 15px;
  }

  .muted {
    color: var(--muted);
  }

  .small {
    font-size: 12px;
  }

  .row {
    display: flex;
    align-items: center;
  }

  .between {
    justify-content: space-between;
  }

  .center {
    justify-content: center;
  }

  .end {
    justify-content: flex-end;
  }

  .gap {
    gap: 8px;
  }

  .wrap {
    flex-wrap: wrap;
  }

  .mini-bar {
    position: relative;
    width: 100%;
    background: var(--surface);
    border-top: 1px solid var(--border);
    border-radius: 0;
    padding: 0;
    text-align: left;
    color: var(--text);
    overflow: hidden;
    flex-shrink: 0;
  }

  .mini-progress {
    height: 3px;
    background: linear-gradient(90deg, var(--accent), var(--accent-2));
    transition: width 0.2s ease;
  }

  .mini-progress.err {
    background: var(--danger);
  }

  .mini-body {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    padding: 10px 16px;
    max-width: 560px;
    margin: 0 auto;
  }

  .mini-left {
    min-width: 0;
    flex: 1;
  }

  .mini-title {
    font-weight: 700;
    font-size: 13px;
  }

  .mini-pill {
    background: var(--surface-2);
    border: 1px solid var(--border);
    color: var(--accent);
    font-size: 12px;
    font-weight: 600;
    padding: 5px 12px;
    border-radius: 999px;
    flex-shrink: 0;
  }

  .btn {
    padding: 9px 14px;
    font-weight: 600;
  }

  .btn.primary {
    background: var(--accent);
    color: #fff;
  }

  .btn.secondary {
    background: var(--surface-2);
    color: var(--text);
    border: 1px solid var(--border);
  }

  .btn.ghost {
    background: transparent;
    color: var(--muted);
    padding: 6px 10px;
  }

  .btn.danger {
    background: var(--danger);
    color: #fff;
  }

  .btn.danger-ghost {
    background: transparent;
    color: var(--danger);
  }

  .link-btn {
    background: transparent;
    color: var(--accent);
    padding: 0;
    font-size: 12px;
    font-weight: 600;
  }

  .peer-list,
  .history-list {
    display: flex;
    flex-direction: column;
    gap: 8px;
  }

  .peer-row {
    display: flex;
    align-items: center;
    gap: 10px;
    width: 100%;
    text-align: left;
    background: var(--surface-2);
    color: var(--text);
    padding: 10px 12px;
    border-radius: 12px;
    border: 1px solid var(--border);
  }

  .peer-row:hover {
    border-color: var(--accent);
  }

  .peer-icon,
  .hist-icon {
    font-size: 20px;
    width: 34px;
    height: 34px;
    border-radius: 10px;
    background: var(--surface);
    display: grid;
    place-items: center;
  }

  .peer-meta,
  .hist-meta {
    flex: 1;
    min-width: 0;
  }

  .peer-name {
    font-weight: 600;
  }

  .send-pill {
    background: var(--accent);
    color: #fff;
    font-size: 12px;
    font-weight: 600;
    padding: 5px 11px;
    border-radius: 999px;
  }

  .empty-state {
    text-align: center;
    color: var(--muted);
    padding: 18px 8px;
    font-size: 13px;
  }

  .code-input {
    flex: 1;
    min-width: 0;
    font-size: 17px;
    letter-spacing: 1.5px;
    font-weight: 700;
    text-align: center;
  }

  .code-box {
    display: flex;
    flex-direction: column;
    align-items: center;
    gap: 12px;
    padding: 12px 0;
  }

  .label {
    font-size: 11px;
    font-weight: 700;
    letter-spacing: 1.5px;
    color: var(--muted);
  }

  .big-code {
    font-size: 36px;
    font-weight: 800;
    letter-spacing: 4px;
    font-variant-numeric: tabular-nums;
    background: linear-gradient(135deg, var(--accent), var(--accent-2));
    -webkit-background-clip: text;
    -webkit-text-fill-color: transparent;
  }

  .badge {
    font-size: 12px;
    font-weight: 600;
    padding: 4px 10px;
    border-radius: 999px;
    background: var(--surface-2);
  }

  .badge.direct,
  .badge.nearby {
    color: var(--accent-2);
  }

  .badge.relay,
  .badge.reconnecting {
    color: var(--warn);
  }

  .status-line {
    margin: 10px 0 8px;
    font-weight: 500;
  }

  .progress-track {
    height: 10px;
    border-radius: 999px;
    background: var(--surface-2);
    overflow: hidden;
    margin-bottom: 8px;
  }

  .progress-fill {
    height: 100%;
    background: linear-gradient(90deg, var(--accent), var(--accent-2));
    transition: width 0.2s ease;
  }

  .progress-fill.err {
    background: var(--danger);
  }

  .file-log {
    margin-top: 12px;
    max-height: 130px;
    overflow-y: auto;
    display: flex;
    flex-direction: column;
    gap: 4px;
    font-size: 12px;
  }

  .log-item.ok {
    color: var(--accent-2);
  }

  .log-item.err {
    color: var(--danger);
  }

  .toggle {
    width: 48px;
    height: 28px;
    border-radius: 999px;
    background: var(--surface-2);
    border: 1px solid var(--border);
    padding: 3px;
    display: flex;
    align-items: center;
  }

  .toggle.on {
    background: var(--accent-2);
    justify-content: flex-end;
  }

  .knob {
    width: 20px;
    height: 20px;
    border-radius: 50%;
    background: #fff;
  }

  .history-row {
    display: flex;
    align-items: center;
    gap: 10px;
    padding: 8px 0;
    border-bottom: 1px solid var(--border);
  }

  .history-row:last-child {
    border-bottom: none;
  }

  .status-pill {
    font-size: 11px;
    font-weight: 700;
    text-transform: uppercase;
    padding: 3px 8px;
    border-radius: 999px;
    background: var(--surface-2);
  }

  .status-pill.completed {
    color: var(--accent-2);
  }

  .status-pill.failed,
  .status-pill.declined {
    color: var(--danger);
  }

  .settings-form {
    display: flex;
    flex-direction: column;
    gap: 12px;
  }

  .field {
    display: flex;
    flex-direction: column;
    gap: 5px;
  }

  .field label {
    font-size: 12px;
    font-weight: 600;
    color: var(--muted);
  }

  .banner.warn {
    background: rgba(245, 158, 11, 0.14);
    border: 1px solid rgba(245, 158, 11, 0.35);
    color: var(--text);
    padding: 10px 12px;
    border-radius: 10px;
    font-size: 12px;
  }

  .banner.err-banner {
    background: rgba(239, 68, 68, 0.12);
    border: 1px solid rgba(239, 68, 68, 0.35);
    color: var(--text);
    padding: 10px 12px;
    border-radius: 10px;
    font-size: 12px;
  }

  .modal-backdrop {
    position: fixed;
    inset: 0;
    background: rgba(0, 0, 0, 0.6);
    display: grid;
    place-items: center;
    padding: 16px;
    z-index: 50;
  }

  .modal {
    width: 100%;
    max-width: 420px;
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    padding: 18px;
    box-shadow: var(--shadow);
  }

  .offer-files {
    margin: 12px 0 16px;
    max-height: 200px;
    overflow-y: auto;
    display: flex;
    flex-direction: column;
    gap: 6px;
    background: var(--surface-2);
    padding: 10px;
    border-radius: 10px;
  }

  .toast {
    position: fixed;
    bottom: 20px;
    left: 50%;
    transform: translateX(-50%);
    background: var(--text);
    color: var(--bg);
    padding: 9px 16px;
    border-radius: 999px;
    font-weight: 600;
    font-size: 13px;
    box-shadow: var(--shadow);
    z-index: 60;
    max-width: 90%;
    text-align: center;
  }

  .web-share-opts,
  .web-share-live {
    margin-top: 12px;
    padding-top: 12px;
    border-top: 1px solid var(--border);
    display: flex;
    flex-direction: column;
    gap: 10px;
  }

  .opt-grid {
    display: grid;
    grid-template-columns: 1fr 1fr;
    gap: 8px;
  }

  .url-pill {
    background: var(--surface-2);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 10px 12px;
    font-family: ui-monospace, SFMono-Regular, Consolas, monospace;
    font-size: 12px;
    word-break: break-all;
    color: var(--accent);
    text-align: center;
  }

  textarea {
    font: inherit;
    color: var(--text);
    background: var(--surface-2);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 10px 12px;
    outline: none;
    resize: vertical;
  }

  textarea:focus {
    border-color: var(--accent);
  }

  .qr-box {
    width: 156px;
    height: 156px;
    margin: 4px auto 2px;
    border-radius: 12px;
    overflow: hidden;
    background: #ffffff;
    box-shadow: 0 4px 16px rgba(0, 0, 0, 0.28);
  }

  .qr-box :global(svg) {
    width: 100%;
    height: 100%;
    display: block;
  }

  .peer-row-wrap {
    display: flex;
    align-items: center;
    gap: 6px;
  }

  .trust-btn {
    background: var(--surface-2);
    border: 1px solid var(--border);
    color: var(--muted);
    width: 38px;
    height: 38px;
    border-radius: 10px;
    font-size: 18px;
    display: grid;
    place-items: center;
    flex-shrink: 0;
  }

  .trust-btn.trusted {
    color: #f59e0b;
    border-color: rgba(245, 158, 11, 0.5);
    background: rgba(245, 158, 11, 0.12);
  }

  .update-banner {
    background: rgba(59, 130, 246, 0.14);
    border: 1px solid rgba(59, 130, 246, 0.35);
    color: var(--text);
    padding: 9px 12px;
    border-radius: 10px;
    font-size: 12.5px;
  }

  .received-text-card {
    border-color: rgba(16, 185, 129, 0.45);
  }

  .received-text-body {
    margin: 0;
    padding: 10px 12px;
    background: var(--surface-2);
    border: 1px solid var(--border);
    border-radius: 10px;
    max-height: 180px;
    overflow: auto;
    white-space: pre-wrap;
    word-break: break-word;
    font-family: ui-monospace, SFMono-Regular, Consolas, monospace;
    font-size: 12.5px;
  }
</style>
