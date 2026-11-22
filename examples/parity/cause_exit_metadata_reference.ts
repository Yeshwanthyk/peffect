// Compare the pinned runtime's metadata, marker and transform observations with Python.
import { Cause, Context, Equal, Exit } from "effect"
import { Interrupt as InternalInterrupt } from "../../vendor/effect-v4/packages/effect/src/internal/effect.ts"
import * as InternalCore from "../../vendor/effect-v4/packages/effect/src/internal/core.ts"

const Request = Context.Service<string>("metadata/Request")
const Attempt = Context.Service<number>("metadata/Attempt")
const request = Context.make(Request, "original")
const collision = Context.make(Request, "new")
const incoming = Context.merge(collision, Context.make(Attempt, 2))
const original = Cause.fromReasons([Cause.makeFailReason("bad"), Cause.makeInterruptReason(7)])
const annotated = Cause.annotate(original, request)
const plain = Cause.annotate(annotated, collision)
const merged = Cause.annotate(annotated, incoming)
const overwritten = Cause.annotate(merged, incoming, { overwrite: true })
const typed = annotated.reasons[0]
const interrupted = annotated.reasons[1]
const bad = Exit.failCause(annotated)
const ok = Exit.succeed(3)

const markerParent = { [Cause.TypeId]: false, [Cause.ReasonTypeId]: 0, ["~effect/Exit"]: undefined }
const markerChild: unknown = Object.create(markerParent)
const calls: Array<string> = []
const uppercase = (value: string) => {
  calls.push(value)
  return value.toUpperCase()
}

const mapCause = Cause.map<string, string>(uppercase)
const mapError = Exit.mapError<string, string>(uppercase)
const mapBoth = Exit.mapBoth({ onFailure: uppercase, onSuccess: (n: number) => n * 2 })
const mapExit = Exit.map((n: number) => n * 2)
const matchExit = Exit.match<number, string, number, number>({
  onSuccess: (n: number) => n,
  onFailure: (c: Cause.Cause<string>) => c.reasons.length
})
const before = calls.length
const mapped = mapCause(annotated)
const mappedFailure = mapError(bad)
const mappedBoth = mapBoth(bad)
const mappedOk = mapExit(ok)
const matchedOk = matchExit(ok)
const matchedBad = matchExit(bad)
const voided = Exit.asVoidAll([bad])

console.log(JSON.stringify({
  metadata: [
    Cause.annotate(original, Context.empty()) === original,
    annotated.reasons[0].annotations !== annotated.reasons[1].annotations,
    annotated.reasons[0].annotations !== request.mapUnsafe,
    plain !== annotated,
    plain.reasons[1] === interrupted,
    [...merged.reasons[0].annotations],
    [...overwritten.reasons[0].annotations],
    Cause.annotations(Cause.fromReasons([merged.reasons[0], overwritten.reasons[1]])).mapUnsafe.get(Request.key),
    Cause.reasonAnnotations(typed).mapUnsafe.get(Request.key),
    Equal.equals(typed, Cause.annotate(original, request).reasons[0]),
    Equal.equals(interrupted, Cause.annotate(original, request).reasons[1]),
    Cause.combine(Cause.fromReasons([interrupted]), Cause.fromReasons([plain.reasons[1]])).reasons.length,
    Cause.combine(Cause.fromReasons([interrupted]), Cause.fromReasons([overwritten.reasons[1]])).reasons.length,
    mapped.reasons[0].annotations === typed.annotations,
    mapped.reasons[1] === interrupted,
    Exit.isFailure(mappedFailure) && mappedFailure.cause.reasons[0].annotations === typed.annotations,
    Exit.isFailure(mappedBoth) && mappedBoth.cause.reasons[1] === interrupted,
    Exit.isFailure(voided) && voided.cause.reasons[0] === typed
  ],
  emptyMetadataEquality: [
    Equal.equals(new InternalCore.Fail("same"), new InternalCore.Fail("same", new Map())),
    Equal.equals(new InternalCore.Die("same"), new InternalCore.Die("same", new Map()))
  ],
  interruptMapIdentity: (() => {
    const shared = new Map<string, unknown>([["metadata/Request", "same"]])
    const first = new InternalInterrupt(7, shared)
    const rewrapped = new InternalInterrupt(7, shared)
    const copied = new InternalInterrupt(7, new Map(shared))
    return [Equal.equals(first, rewrapped),
      Cause.combine(Cause.fromReasons([first]), Cause.fromReasons([rewrapped])).reasons.length,
      Equal.equals(first, copied),
      Cause.combine(Cause.fromReasons([first]), Cause.fromReasons([copied])).reasons.length]
  })(),
  readerIdentity: [original, annotated].map((cause) => {
    const reason = cause.reasons[0]
    const r1 = Cause.reasonAnnotations(reason)
    const r2 = Cause.reasonAnnotations(reason)
    const a1 = Cause.annotations(cause)
    const a2 = Cause.annotations(cause)
    return [r1 !== r2, r1.mapUnsafe === reason.annotations,
      a1 !== a2, a1.mapUnsafe !== a2.mapUnsafe,
      a1.mapUnsafe !== reason.annotations]
  }),
  markers: [
    Cause.isCause(markerChild), Cause.isReason(markerChild), Exit.isExit(markerChild),
    Cause.isCause({ reasons: [] }), Cause.isReason({ _tag: "Fail" }), Exit.isExit({ _tag: "Success" }),
    Cause.isCause(original), Cause.isReason(typed), Exit.isExit(ok), Exit.isExit(bad)
  ],
  upstreamVariantTags: [
    Cause.isFailReason({ _tag: "Fail" } as never), Cause.isDieReason({ _tag: "Die" } as never),
    Cause.isInterruptReason({ _tag: "Interrupt" } as never),
    Exit.isSuccess({ _tag: "Success" } as never), Exit.isFailure({ _tag: "Failure" } as never)
  ],
  calls: [
    before, [...calls],
    Equal.equals(Cause.map(annotated, uppercase), mapped),
    Equal.equals(Exit.mapError(bad, uppercase), mappedFailure),
    Equal.equals(Exit.mapBoth(bad, { onFailure: uppercase, onSuccess: String }), mappedBoth),
    Equal.equals(Exit.map(ok, (n) => n * 2), mappedOk),
    Exit.match(ok, { onSuccess: (n) => n, onFailure: () => -1 }) === matchedOk, matchedBad,
    Cause.combine(Cause.empty)(original) === original, Cause.combine(Cause.empty, original) === original,
    Cause.annotate(request)(original).reasons[0].annotations.get("metadata/Request"),
    mapExit(bad) === bad, mapError(ok) === ok, Exit.asVoid(bad) === bad
  ]
}))
