// @ts-expect-error - CJS module
import BedrockSqlite from 'bedrock-sqlite'
import { describe, expect, it } from 'vitest'

import { DurableWatermarkState } from './watermark.js'

function fixture() {
  const db = new BedrockSqlite.Database(':memory:')
  const watermarks = new DurableWatermarkState({
    exec(sql, ...params) {
      const stmt = db.prepare(sql)
      const rows = stmt.reader ? stmt.all(...params) : []
      if (!stmt.reader) stmt.run(...params)
      return { one: () => rows[0], toArray: () => rows }
    },
  })
  watermarks.ensureTables()
  const sequence = '_orez___zero_watermark'
  const addSequence = (name: string, last = 0) => {
    db.exec(
      'CREATE TABLE "' +
        name +
        '" (dummy INTEGER PRIMARY KEY, last_value INTEGER, is_called INTEGER)'
    )
    db.prepare('INSERT INTO "' + name + '" VALUES (1, ?, ?)').run(last || 1, last ? 1 : 0)
  }
  addSequence(sequence)
  const read = (name = sequence) =>
    db.prepare('SELECT last_value, is_called FROM "' + name + '"').get()
  const append = (id: number) =>
    db
      .prepare(
        "INSERT INTO _zero_changes (watermark, table_name, op) VALUES (?, 'item', 'INSERT')"
      )
      .run(id)
  return { db, watermarks, append, addSequence, read }
}

describe('DurableWatermarkState', () => {
  it('does not reuse watermarks after consumed changes are purged', () => {
    const { db, watermarks, append, read } = fixture()
    expect(watermarks.current()).toBe(0)
    for (const id of [1, 2]) {
      expect(watermarks.next()).toBe(id)
      append(id)
      watermarks.mark(id)
      db.exec('DELETE FROM _zero_changes')
    }
    expect(read()).toEqual({ last_value: 2, is_called: 1 })
  })

  it('synchronizes from existing change rows and sequence state', () => {
    const { db, watermarks, append, addSequence, read } = fixture()
    append(7)
    expect(watermarks.current()).toBe(7)
    expect(read()).toEqual({ last_value: 7, is_called: 1 })
    addSequence('another_ZERO.watermark', 9)
    expect(watermarks.current()).toBe(9)
    expect(db.prepare('SELECT last_value FROM _zero_change_state').get().last_value).toBe(
      9
    )
  })

  it('leaves rollback, backup and non-ASCII lookalikes alone', () => {
    const { watermarks, addSequence, read } = fixture()
    const copies = [
      '_orez_tx_deadbeef_0__orez___zero_watermark',
      '_orez_bk_archive_zero_watermark',
      'unrelated_zero_watermarK',
    ]
    for (const copy of copies) addSequence(copy, 12)
    watermarks.mark(3)
    expect(watermarks.current()).toBe(3)
    expect(read()).toEqual({ last_value: 3, is_called: 1 })
    for (const copy of copies) expect(read(copy).last_value).toBe(12)
  })
})
