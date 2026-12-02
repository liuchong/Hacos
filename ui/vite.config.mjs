import { existsSync, readFileSync } from "node:fs"
import path from "node:path"
import { fileURLToPath } from "node:url"
import * as eliCompiler from "eliscript/compiler"

const here = path.dirname(fileURLToPath(import.meta.url))
const toDataUrl = (srcPath, extraReplace) => {
  let code = eliCompiler.compile_string_with_source_map(readFileSync(srcPath, "utf8"), srcPath).javascript
  if (extraReplace) code = extraReplace(code)
  return `data:text/javascript;base64,${Buffer.from(code).toString("base64")}`
}

const elxPluginPath = path.join(here, "build", "vite-elx-plugin.eli")
const elxPluginUrl = toDataUrl(elxPluginPath)
const configPath = path.join(here, "build", "vite-config.eli")
const configUrl = toDataUrl(configPath, (code) => code.replaceAll("./vite-elx-plugin.eli", elxPluginUrl))
const mod = await import(configUrl)
const hasDist = existsSync(path.join(here, "elide/packages/compiler/dist/index.mjs"))
if (!hasDist) throw new Error("Run `bun ui/run.mjs ui/build/elide-build.eli` before running Vite")
export default mod.createViteConfig(here)
