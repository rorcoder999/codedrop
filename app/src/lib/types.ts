export interface Settings {
  deviceName: string;
  downloadDir: string;
  serverUrl: string;
  relayUrl: string;
  theme: "system" | "dark" | "black" | "light";
  nearbyVisible: boolean;
  trustedFingerprints: string[];
}

export interface PeerDto {
  alias: string;
  deviceModel: string;
  deviceType: string;
  fingerprint: string;
  ip: string;
  port: number;
  isCodedrop: boolean;
}

export interface OfferFileDto {
  path: string;
  size: number;
}

export interface OfferDto {
  mode: "code" | "nearby";
  senderName: string;
  fingerprint: string;
  isCodedrop: boolean;
  files: OfferFileDto[];
  totalSize: number;
}

export interface PendingSharedDto {
  paths: string[];
  text: string | null;
}

export interface SelectedItemDto {
  path: string;
  name: string;
  size: number;
  isDir: boolean;
}

export interface HistoryEntry {
  id: string;
  direction: "send" | "receive";
  mode: "code" | "nearby";
  peer: string;
  fileCount: number;
  totalBytes: number;
  status: "completed" | "failed" | "cancelled" | "declined";
  timestamp: string;
}

export interface WebShareInfo {
  url: string;
  localUrl: string;
  publicInternet: boolean;
  encrypted: boolean;
  pin: string | null;
  maxDownloads: number | null;
  downloads: number;
  expiresInSecs: number | null;
  fileCount: number;
  totalBytes: number;
  allowUpload: boolean;
}

export type WebShareEvent =
  | { kind: "updated"; downloads: number; maxDownloads: number | null }
  | { kind: "uploaded"; filename: string; path: string; size: number }
  | { kind: "ended"; reason: string };

export type UiEvent =
  | { kind: "status"; message: string }
  | { kind: "code"; display: string; link: string }
  | { kind: "peerJoined" }
  | { kind: "path"; path: "direct" | "relay" | "unknown" }
  | { kind: "nearby" }
  | { kind: "progress"; done: number; total: number; bytesPerSec: number }
  | { kind: "fileFinished"; path: string }
  | { kind: "fileFailed"; path: string; reason: string }
  | { kind: "textReceived"; title: string; text: string; sender: string }
  | { kind: "reconnecting" }
  | { kind: "receivers"; active: number; completed: number }
  | { kind: "finished" }
  | { kind: "declined" }
  | { kind: "cancelled" }
  | { kind: "error"; message: string };
