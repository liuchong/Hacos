import { existsSync, readFileSync } from "node:fs"
import path from "node:path"
import * as eliCompiler from "eliscript/compiler"

const eliCompilerPath = new URL(import.meta.resolve("eliscript/compiler")).pathname
const eliRuntimeDir = path.dirname(new URL(import.meta.resolve("eliscript/runtime/unicode-case.mjs")).pathname)

Bun.plugin({
  name: "hacos:eli-runner",
  setup(build) {
    build.onResolve({ filter: /^eliscript\// }, (args) => {
      if (args.path === "eliscript/compiler") return { path: eliCompilerPath }
      if (args.path.startsWith("eliscript/runtime/")) {
        return { path: path.join(eliRuntimeDir, args.path.slice("eliscript/runtime/".length)) }
      }
      return undefined
    })
    build.onLoad({ filter: /\.eli$/ }, async (args) => {
      const compiled = eliCompiler.compile_string_with_source_map(readFileSync(args.path, "utf8"), args.path)
      return { contents: compiled.javascript, loader: "js" }
    })
    build.onLoad({ filter: /\.elx$/ }, async (args) => {
      const elideCompPath = path.resolve(import.meta.dir, "elide/packages/compiler/dist/index.mjs")
      if (!existsSync(elideCompPath)) throw new Error("Run `bun ui/run.mjs ui/build/elide-build.eli` before loading .elx")
      const { compileElxToJs } = await import(elideCompPath)
      const compiled = compileElxToJs(readFileSync(args.path, "utf8"), args.path, eliCompiler)
      return { contents: compiled.javascript, loader: "js" }
    })
  },
})

const target = process.argv[2]
if (!target) {
  console.error("Usage: bun ui/run.mjs <script.eli> [args...]")
  process.exit(2)
}
const mod = await import(path.resolve(process.cwd(), target))
if (typeof mod.main === "function") await mod.main(process.argv.slice(3))
