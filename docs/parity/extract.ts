// Mechanical inventory of an upstream module surface, read with the TypeScript compiler.
//
// Run from the repository root (pinned TypeScript from examples/parity, nothing installed):
//   bun docs/parity/extract.ts --root vendor/effect-v4/packages/effect/src Effect Queue ...
// Prints JSON on stdout: one entry per module, one row per export, namespace export and
// type member. It records facts only (names, declaration kinds, bindings, signatures, option
// property names and extraction limits); dispositions live in docs/parity/ledger.toml.
import ts from "../../examples/parity/node_modules/typescript/lib/typescript.js"
import { createHash } from "node:crypto"
import { readFileSync } from "node:fs"
import { relative, resolve } from "node:path"

type Row = {
  key: string
  module: string
  name: string
  kind: string
  space: Array<string>
  line: number
  binding?: string
  dual?: boolean
  inherited?: boolean
  computed?: boolean
  signatures?: Array<string>
  options?: Record<string, Array<string>>
  limits?: Array<string>
}

const args = process.argv.slice(2)
const rootFlag = args.indexOf("--root")
if (rootFlag < 0 || args.length < rootFlag + 3) {
  throw new Error("usage: extract.ts --root <src dir> <Module> [<Module> ...]")
}
const root = resolve(args[rootFlag + 1])
const modules = args.filter((_, i) => i !== rootFlag && i !== rootFlag + 1)
const files = modules.map((m) => resolve(root, `${m}.ts`))

const program = ts.createProgram(files, {
  target: ts.ScriptTarget.ES2022,
  module: ts.ModuleKind.Preserve,
  moduleResolution: ts.ModuleResolutionKind.Bundler,
  strict: true,
  exactOptionalPropertyTypes: true,
  allowImportingTsExtensions: true,
  noEmit: true,
  skipLibCheck: true,
  types: []
})
// Any diagnostic invalidates the inventory: an unresolved import or `export *` silently drops
// exports, and a type error can change what a signature resolves to. The pinned vendor
// compiles with none under these options, so nothing is filtered.
const diagnostics = [
  ...program.getOptionsDiagnostics(),
  ...program.getGlobalDiagnostics(),
  ...program.getSyntacticDiagnostics(),
  ...program.getSemanticDiagnostics()
]
if (diagnostics.length > 0) {
  const host = { getCanonicalFileName: (f: string) => f, getCurrentDirectory: () => root, getNewLine: () => "\n" }
  process.stderr.write(ts.formatDiagnostics(diagnostics, host))
  process.stderr.write(`extract.ts: ${diagnostics.length} TypeScript diagnostics; inventory not written\n`)
  process.exit(1)
}
const checker = program.getTypeChecker()
const F = ts.TypeFormatFlags.NoTruncation | ts.TypeFormatFlags.WriteArrowStyleSignature
const OPTION_NAME = /^options?$|Options$/

const lineOf = (node: ts.Node) =>
  node.getSourceFile().getLineAndCharacterOfPosition(node.getStart()).line + 1
const relFile = (node: ts.Node) => relative(root, node.getSourceFile().fileName)
const resolveAlias = (s: ts.Symbol) => (s.flags & ts.SymbolFlags.Alias ? checker.getAliasedSymbol(s) : s)

function spaceOf(s: ts.Symbol): Array<string> {
  const out: Array<string> = []
  if (s.flags & ts.SymbolFlags.Value) out.push("value")
  if (s.flags & ts.SymbolFlags.Type) out.push("type")
  if (s.flags & ts.SymbolFlags.Namespace) out.push("namespace")
  return out
}

function kindOf(s: ts.Symbol): string {
  const kinds = (s.declarations ?? []).map((d) => ts.SyntaxKind[d.kind])
  return [...new Set(kinds)].join("+") || "unknown"
}

// One level only: an export bound to an internal `const x = dual(...)` is dual too.
function isDualInit(d: ts.Declaration): boolean {
  if (!ts.isVariableDeclaration(d) || d.initializer === undefined) return false
  let init: ts.Expression = d.initializer
  while (ts.isAsExpression(init) || ts.isSatisfiesExpression(init) || ts.isParenthesizedExpression(init)) {
    init = init.expression
  }
  if (!ts.isCallExpression(init)) return false
  const callee = init.expression.getText()
  return callee === "dual" || callee.endsWith(".dual")
}

// How a value export is bound: its own function, another export of this module (a public
// alias), an implementation elsewhere (internal module), dual(...), or another expression.
function bindingOf(decl: ts.Declaration, moduleExports: Set<ts.Symbol>): { binding: string; dual: boolean } {
  if (ts.isFunctionDeclaration(decl)) return { binding: "function", dual: false }
  if (ts.isClassDeclaration(decl)) return { binding: "class", dual: false }
  if (!ts.isVariableDeclaration(decl) || decl.initializer === undefined) {
    return { binding: ts.SyntaxKind[decl.kind], dual: false }
  }
  let init: ts.Expression = decl.initializer
  while (ts.isAsExpression(init) || ts.isSatisfiesExpression(init) || ts.isParenthesizedExpression(init)) {
    init = init.expression
  }
  if (ts.isIdentifier(init) || ts.isPropertyAccessExpression(init)) {
    const target = checker.getSymbolAtLocation(init)
    if (target !== undefined) {
      const resolved = resolveAlias(target)
      if (moduleExports.has(resolved)) return { binding: `alias:${resolved.name}`, dual: false }
      const d = resolved.declarations?.[0]
      if (d !== undefined) return { binding: `binds:${relFile(d)}#${resolved.name}`, dual: isDualInit(d) }
    }
    return { binding: `binds:${init.getText()}`, dual: false }
  }
  if (ts.isCallExpression(init)) {
    const callee = init.expression.getText()
    const isDual = callee === "dual" || callee.endsWith(".dual")
    return { binding: isDual ? "dual" : `call:${callee}`, dual: isDual }
  }
  if (ts.isArrowFunction(init) || ts.isFunctionExpression(init)) return { binding: "inline-function", dual: false }
  return { binding: `expression:${ts.SyntaxKind[init.kind]}`, dual: false }
}

// Option-bag candidates in a union: anonymous object literals or *Options types without call
// signatures (so `Effect | { concurrency }` contributes only the options side).
function isOptionBag(t: ts.Type): boolean {
  if (t.getCallSignatures().length > 0) return false
  const name = t.aliasSymbol?.name ?? t.getSymbol()?.name ?? ""
  return name === "__type" || name === "__object" || /Options$/.test(name)
}

function objectProps(type: ts.Type, limits: Set<string>, label: string): Array<string> {
  let t = type
  for (let i = 0; i < 3; i++) {
    const stripped = t.isUnion() ? t.types.filter((p) => !(p.flags & ts.TypeFlags.Nullable)) : [t]
    if (stripped.length === 1) t = stripped[0]
    if (!(t.flags & (ts.TypeFlags.TypeParameter | ts.TypeFlags.Substitution | ts.TypeFlags.Conditional))) break
    t = checker.getBaseConstraintOfType(t) ?? t
  }
  const parts = t.isUnion() ? t.types.filter((p) => !(p.flags & ts.TypeFlags.Nullable)) : [t]
  const bags = parts.length > 1 ? parts.filter(isOptionBag) : parts
  const names = new Set<string>()
  for (const part of bags) {
    if (!(part.flags & ts.TypeFlags.Object) && !part.isIntersection()) continue
    for (const p of checker.getPropertiesOfType(part)) names.add(p.name)
  }
  if (names.size === 0) limits.add(`options:${label}: no properties resolved from ${checker.typeToString(t)}`)
  return [...names].sort()
}

function isOptionParam(p: ts.Symbol): boolean {
  const d = p.valueDeclaration
  if (d === undefined || !ts.isParameter(d)) return false
  if (!ts.isIdentifier(d.name)) return true // destructured parameter
  return OPTION_NAME.test(d.name.text) || (d.type !== undefined && ts.isTypeLiteralNode(d.type))
}

// Containers whose first type argument is followed when it is callable, so a constructor
// returning `Effect<(effect, options) => Fiber>` still reports the inner options.
const WRAPPERS = new Set(["Effect", "Promise"])
// Hops (returned function or unwrapped container) followed below a top-level signature.
const MAX_HOPS = 3

function unwrap(t: ts.Type): { name: string; inner: ts.Type } | undefined {
  const symbol = t.aliasSymbol ?? t.getSymbol()
  if (symbol === undefined || !WRAPPERS.has(symbol.name)) return undefined
  const args = t.aliasSymbol !== undefined
    ? t.aliasTypeArguments
    : (ts.getObjectFlags(t) & ts.ObjectFlags.Reference ? checker.getTypeArguments(t as ts.TypeReference) : undefined)
  const inner = args?.[0]
  return inner === undefined ? undefined : { name: symbol.name, inner }
}

// Signature text plus option property names, following returned functions (the data-last
// half of a dual API, a curried constructor) and callable results inside Effect or Promise,
// up to MAX_HOPS. Labels record the path: `0>Effect>0.options` is the options parameter of
// the function produced by the Effect that signature 0 returns.
function describeSignatures(type: ts.Type, decl: ts.Node, row: Row) {
  const limits = new Set<string>(row.limits ?? [])
  const options: Record<string, Array<string>> = {}
  const signatures: Array<string> = []
  const follow = (t: ts.Type, hops: number, prefix: string) => {
    const calls = t.getCallSignatures()
    const wrapped = calls.length > 0 ? undefined : unwrap(t)
    const next = wrapped !== undefined && (wrapped.inner.getCallSignatures().length > 0 || unwrap(wrapped.inner) !== undefined)
    if (calls.length === 0 && !next) return
    if (hops > MAX_HOPS) {
      limits.add(`options: return chain not followed past ${MAX_HOPS} hops at ${prefix}`)
      return
    }
    if (calls.length > 0) visit(calls, hops, prefix)
    else follow(wrapped!.inner, hops + 1, `${prefix}${wrapped!.name}>`)
  }
  const visit = (sigs: ReadonlyArray<ts.Signature>, hops: number, prefix: string) => {
    sigs.forEach((sig, i) => {
      if (hops === 0) signatures.push(checker.signatureToString(sig, decl, F))
      for (const p of sig.getParameters()) {
        if (!isOptionParam(p)) continue
        const label = `${prefix}${i}.${p.name}`
        options[label] = objectProps(checker.getTypeOfSymbolAtLocation(p, decl), limits, label)
      }
      follow(checker.getReturnTypeOfSignature(sig), hops + 1, `${prefix}${i}>`)
    })
  }
  visit(type.getCallSignatures(), 0, "")
  if (type.getConstructSignatures().length > 0) {
    type.getConstructSignatures().forEach((sig) => signatures.push(`new ${checker.signatureToString(sig, decl, F)}`))
  }
  if (signatures.length > 0) row.signatures = signatures
  if (Object.keys(options).length > 0) row.options = options
  limits.add("options: only parameters named option(s)/*Options, object literals or destructured")
  row.limits = [...limits].sort()
}

// Computed keys are named by the declaring module of their key expression, so that
// Equal.symbol and Hash.symbol (both written `[symbol]` in source) stay distinct.
function computedName(name: ts.ComputedPropertyName): string {
  const expr = name.expression
  const target = checker.getSymbolAtLocation(expr)
  const decl = target === undefined ? undefined : resolveAlias(target).declarations?.[0]
  if (ts.isIdentifier(expr) && decl !== undefined) {
    return `[${relFile(decl).replace(/\.d?\.?ts$/, "")}.${resolveAlias(target!).name}]`
  }
  return `[${expr.getText()}]`
}

function memberName(p: ts.Symbol): { name: string; computed: boolean } {
  const d = p.declarations?.[0]
  const named = d !== undefined && ts.isNamedDeclaration(d) && d.name !== undefined ? d.name : undefined
  if (named !== undefined && ts.isComputedPropertyName(named)) return { name: computedName(named), computed: true }
  if (p.escapedName.toString().startsWith("__@")) return { name: `[${p.name}]`, computed: true }
  return { name: p.name, computed: false }
}

function memberRows(owner: ts.Symbol, module: string, parentKey: string, line: number): Array<Row> {
  const decls = owner.declarations ?? []
  const shaped = decls.some((d) => ts.isInterfaceDeclaration(d) || ts.isClassDeclaration(d) || ts.isTypeAliasDeclaration(d))
  if (!shaped) return []
  const rows: Array<Row> = []
  const type = checker.getDeclaredTypeOfSymbol(owner)
  const own = new Set<ts.Node>(decls)
  if (type.isUnion() || (!(type.flags & ts.TypeFlags.Object) && !type.isIntersection())) {
    rows.push({
      key: `${parentKey}#(shape)`, module, name: "(shape)", kind: "type-shape", space: ["type"], line,
      limits: [`members not enumerated: declared type is ${checker.typeToString(type, undefined, F | ts.TypeFormatFlags.InTypeAlias)}`]
    })
    return rows
  }
  const add = (name: string, kind: string, decl: ts.Node | undefined, extra: Partial<Row>, t?: ts.Type) => {
    const row: Row = {
      key: `${parentKey}#${name}`, module, name, kind, space: ["member"],
      line: decl === undefined ? line : lineOf(decl), ...extra
    }
    if (decl !== undefined && relFile(decl) !== `${module}.ts`) row.binding = `declared:${relFile(decl)}`
    if (row.binding !== undefined && extra.inherited) {
      row.limits = [`signatures: not repeated; see ${row.binding.slice("declared:".length)}:${row.line}`]
    } else if (t !== undefined && decl !== undefined) describeSignatures(t, decl, row)
    rows.push(row)
  }
  for (const p of checker.getPropertiesOfType(type)) {
    const d = p.declarations?.[0]
    const { name, computed } = memberName(p)
    const inherited = d === undefined || !own.has(d.parent)
    const t = d === undefined ? undefined : checker.getTypeOfSymbolAtLocation(p, d)
    const kind = d === undefined ? "member" : ts.SyntaxKind[d.kind]
    add(name, kind, d, { ...(inherited ? { inherited } : {}), ...(computed ? { computed } : {}) }, t)
  }
  type.getCallSignatures().forEach((s, i) => add(`(call ${i})`, "call-signature", s.getDeclaration(), {}))
  type.getConstructSignatures().forEach((s, i) => add(`(new ${i})`, "construct-signature", s.getDeclaration(), {}))
  for (const info of checker.getIndexInfosOfType(type)) {
    add(`[index:${checker.typeToString(info.keyType)}]`, "index-signature", info.declaration, {})
  }
  // Static side of a class: static methods and properties.
  const classDecl = decls.find(ts.isClassDeclaration)
  if (classDecl !== undefined) {
    const staticType = checker.getTypeOfSymbolAtLocation(owner, classDecl)
    for (const p of checker.getPropertiesOfType(staticType)) {
      if (p.name === "prototype") continue
      const d = p.declarations?.[0]
      const { name, computed } = memberName(p)
      add(`static ${name}`, d === undefined ? "member" : ts.SyntaxKind[d.kind], d,
        computed ? { computed } : {}, d === undefined ? undefined : checker.getTypeOfSymbolAtLocation(p, d))
    }
  }
  return rows
}

function exportRows(
  exported: ts.Symbol, module: string, prefix: string, moduleExports: Set<ts.Symbol>, depth: number
): Array<Row> {
  const resolved = resolveAlias(exported)
  const decls = resolved.declarations ?? []
  const decl = decls[0]
  const name = `${prefix}${exported.name}`
  const key = `${module}:${name}`
  if (decl === undefined) {
    return [{ key, module, name, kind: "unresolved", space: [], line: 0, limits: ["no declaration resolved"] }]
  }
  const row: Row = { key, module, name, kind: kindOf(resolved), space: spaceOf(resolved), line: lineOf(decl) }
  if (relFile(decl) !== `${module}.ts`) row.binding = `reexport:${relFile(decl)}#${resolved.name}`
  const valueDecl = resolved.valueDeclaration
  if (valueDecl !== undefined && row.binding === undefined) {
    const b = bindingOf(valueDecl, moduleExports)
    row.binding = b.binding
    if (b.dual) row.dual = true
  }
  if (valueDecl !== undefined && !(resolved.flags & ts.SymbolFlags.Class)) {
    describeSignatures(checker.getTypeOfSymbolAtLocation(resolved, valueDecl), valueDecl, row)
  }
  const rows = [row, ...memberRows(resolved, module, key, row.line)]
  if (resolved.flags & ts.SymbolFlags.Namespace && depth < 2) {
    for (const inner of checker.getExportsOfModule(resolved)) {
      rows.push(...exportRows(inner, module, `${name}.`, moduleExports, depth + 1))
    }
  }
  return rows
}

const out = modules.map((module, i) => {
  const sf = program.getSourceFile(files[i])
  if (sf === undefined) throw new Error(`not in program: ${files[i]}`)
  const moduleSymbol = checker.getSymbolAtLocation(sf)
  if (moduleSymbol === undefined) throw new Error(`${module}: not a module`)
  const exportsList = checker.getExportsOfModule(moduleSymbol)
  const resolvedExports = new Set(exportsList.map(resolveAlias))
  const rows = exportsList.flatMap((s) => exportRows(s, module, "", resolvedExports, 0))
  rows.sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0))
  return {
    module,
    sha256: createHash("sha256").update(readFileSync(files[i])).digest("hex"),
    rows
  }
})
process.stdout.write(`${JSON.stringify({ typescript: ts.version, modules: out }, null, 1)}\n`)
