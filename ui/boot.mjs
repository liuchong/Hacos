import { mount } from "elide/dom"
import { AppRoot } from "./app/src/main.elx"
import { initMobileBridge } from "./bridge/mobile.eli"

export function registerServiceWorker(hostBridge) {
  if (hostBridge || typeof navigator === "undefined" || !("serviceWorker" in navigator)) return
  const { protocol, hostname } = globalThis.location || {}
  if (protocol === "https:" || hostname === "localhost" || hostname === "127.0.0.1") {
    navigator.serviceWorker.register("./sw.js").catch(() => undefined)
  }
}

export function bootApp(containerId = "root", hostBridge = globalThis.__HACOS_BRIDGE__, mobileBridge = globalThis.__HACOS_MOBILE_BRIDGE__) {
  const target = document.getElementById(containerId)
  if (!target) throw new Error(`Missing mount container #${containerId}`)
  const isMobile = document.documentElement?.dataset?.surface === "mobile" || Boolean(globalThis.Capacitor)
  const activeMobileBridge = mobileBridge || (isMobile ? initMobileBridge() : undefined)
  registerServiceWorker(hostBridge)
  return mount(AppRoot, target, { bridge: hostBridge, mobileBridge: activeMobileBridge, isMobile })
}

if (typeof document !== "undefined") bootApp()
