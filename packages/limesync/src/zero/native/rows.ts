import type { Format, JSONValue } from './types.js'

export type Entry = {
  id: number
  key: string
  value: unknown
  refs: number
  children: readonly Entry[]
}

// a watch's hold on its result: the interned top-level values it references
export type Held = readonly Entry[]

export const EMPTY_ROWS: readonly never[] = Object.freeze([])

function hasRelationships(format?: Format): format is Format & {
  relationships: Record<string, Format>
} {
  if (!format?.relationships) return false
  for (const _ in format.relationships) return true
  return false
}

function rowFormat(format?: Format): Format | undefined {
  return hasRelationships(format) ? { relationships: format.relationships } : undefined
}

function isRow(value: JSONValue): value is { readonly [key: string]: JSONValue } {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}

// every watch reading an unchanged row gets the same frozen object, so
// consumers compare rows by identity. an entry is counted once per reference
// from a watch's current result or from a parent entry, and leaves at zero.
export class RowTable {
  private entries = new Map<string, Entry>()
  private nextID = 0

  get size(): number {
    return this.entries.size
  }

  // builds a result that is not a list. the caller owns the returned hold.
  result(value: JSONValue, format?: Format): { value: unknown; held: Held } {
    if (format?.singular && value === null) return { value: undefined, held: [] }
    const entry = this.row(value, format)
    return { value: entry.value, held: [entry] }
  }

  // appends a run of a list result: new rows, or with previous, indexes into
  // that result. the caller owns what is appended, even when this throws.
  append(
    held: Entry[],
    items: readonly (number | JSONValue)[],
    format?: Format,
    previous?: Held
  ) {
    const rows = rowFormat(format)
    for (const item of items) {
      if (!previous || typeof item !== 'number') {
        held.push(this.row(item, rows))
        continue
      }
      const row = previous[item]
      if (!row) throw new Error('Native Zero patch references a missing row')
      row.refs++
      held.push(row)
    }
  }

  list(held: Entry[]): { value: readonly unknown[]; held: Held } {
    return {
      value: held.length ? Object.freeze(held.map((entry) => entry.value)) : EMPTY_ROWS,
      held,
    }
  }

  release(held: Held) {
    for (const entry of held) this.drop(entry)
  }

  clear() {
    this.entries.clear()
  }

  private drop(entry: Entry) {
    if (--entry.refs > 0) return
    this.entries.delete(entry.key)
    for (const child of entry.children) this.drop(child)
  }

  // the caller owns one reference to the returned entry, and hands its
  // references to the children over to it
  private take(key: string, children: readonly Entry[], build: () => unknown): Entry {
    const existing = this.entries.get(key)
    if (existing) {
      // an equal key names the same children, which the entry already holds
      for (const child of children) this.drop(child)
      existing.refs++
      return existing
    }
    const entry: Entry = { id: ++this.nextID, key, value: build(), refs: 1, children }
    this.entries.set(key, entry)
    return entry
  }

  private row(value: JSONValue, format?: Format): Entry {
    if (!isRow(value)) return this.json(value)
    const relationships = hasRelationships(format) ? format.relationships : undefined
    const columns: Record<string, JSONValue> = {}
    const children: Entry[] = []
    const shared: [string, unknown][] = []
    let sharedKey = ''
    for (const name in value) {
      if (!Object.hasOwn(value, name)) continue
      const field = value[name]!
      if (relationships && Object.hasOwn(relationships, name)) {
        const child = this.relation(field, relationships[name]!)
        sharedKey += 'r' + JSON.stringify(name) + (child ? child.id : '-')
        if (child) children.push(child)
        shared.push([name, child?.value])
      } else if (field !== null && typeof field === 'object') {
        const child = this.json(field)
        sharedKey += 'j' + JSON.stringify(name) + child.id
        children.push(child)
        shared.push([name, child.value])
      } else columns[name] = field
    }
    // json escapes control characters, so the separator cannot occur in columns
    return this.take(JSON.stringify(columns) + '\0' + sharedKey, children, () => {
      if (!shared.length) return Object.freeze(value)
      const row: Record<string, unknown> = { ...value }
      for (const [name, field] of shared) row[name] = field
      return Object.freeze(row)
    })
  }

  // json values are shared by content, so a new row version keeps its unchanged
  // json columns
  private json(value: JSONValue): Entry {
    return this.take('j' + JSON.stringify(value), [], () =>
      value !== null && typeof value === 'object' ? deepFreeze(value) : value
    )
  }

  // a singular relationship to no row reads undefined, like a singular query
  private relation(value: JSONValue, format: Format): Entry | undefined {
    if (format.singular && value === null) return undefined
    if (!Array.isArray(value)) return this.row(value, format)
    const rows = rowFormat(format)
    const children = value.map((row) => this.row(row, rows))
    let key = '['
    for (const child of children) key += child.id + ','
    return this.take(key, children, () =>
      children.length ? Object.freeze(children.map((child) => child.value)) : EMPTY_ROWS
    )
  }
}

// json values arrive freshly parsed, so nothing below them is frozen yet
function deepFreeze<T extends object>(value: T): T {
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) {
      const item: unknown = value[i]
      if (item !== null && typeof item === 'object') deepFreeze(item)
    }
  } else {
    for (const key in value) {
      const field: unknown = value[key]
      if (field !== null && typeof field === 'object') deepFreeze(field)
    }
  }
  return Object.freeze(value)
}
