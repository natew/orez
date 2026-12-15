import { execFileSync } from 'node:child_process'
import { existsSync, mkdirSync, rmSync } from 'node:fs'
import { createRequire } from 'node:module'
import { resolve } from 'node:path'

import { describe, it, expect, beforeAll, beforeEach, afterEach, afterAll } from 'vitest'

// skip all tests if wasm binary not built yet
const wasmPath = resolve(__dirname, '..', 'dist', 'sqlite3.wasm')
const wasmBuilt = existsSync(wasmPath)

const describeIfBuilt = wasmBuilt ? describe : describe.skip

const require = createRequire(import.meta.url)
const Database = wasmBuilt && require('bedrock-sqlite').Database

const TEST_DIR = resolve(__dirname, '..', '.test-data')
let dbCounter = 0

function testDb(): string {
  return resolve(TEST_DIR, `test-${++dbCounter}-${Date.now()}.db`)
}

beforeAll(() => {
  if (wasmBuilt) mkdirSync(TEST_DIR, { recursive: true })
})

afterAll(() => {
  if (wasmBuilt && existsSync(TEST_DIR)) {
    rmSync(TEST_DIR, { recursive: true, force: true })
  }
})

describeIfBuilt('Database', () => {
  it('exposes the same constructors to Node ESM and CommonJS', () => {
    // vitest transforms imports before node can check the named exports
    execFileSync(process.execPath, [
      '--input-type=module',
      '-e',
      `import assert from 'node:assert/strict'
       import { createRequire } from 'node:module'
       import sqlite, { Database, SqliteError } from 'bedrock-sqlite'
       assert.equal(sqlite, createRequire(import.meta.url)('bedrock-sqlite'))
       assert.equal(Database, sqlite.Database)
       assert.equal(SqliteError, sqlite.SqliteError)`,
    ])
  })

  it('opens and closes a database', () => {
    const db = new Database(testDb())
    expect(db.open).toBe(true)
    db.close()
    expect(db.open).toBe(false)
  })

  it('creates in-memory database with :memory:', () => {
    const db = new Database(':memory:')
    expect(db.open).toBe(true)
    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)')
    db.exec("INSERT INTO t VALUES (1, 'hello')")
    const row = db.prepare('SELECT * FROM t WHERE id = ?').get(1)
    expect(row).toEqual({ id: 1, val: 'hello' })
    db.close()
  })

  it('throws on invalid path with fileMustExist', () => {
    expect(
      () => new Database('/nonexistent/path/db.sqlite', { fileMustExist: true })
    ).toThrow()
  })

  it('accepts double-quoted strings only when doubleQuotedStrings is set', () => {
    const query = 'SELECT "x" AS v'
    const strict = new Database(':memory:')
    expect(() => strict.prepare(query)).toThrow(/no such column/)
    strict.close()
    const lenient = new Database(':memory:', { doubleQuotedStrings: true })
    expect(lenient.prepare(query).get()).toEqual({ v: 'x' })
    lenient.close()
  })
})

describeIfBuilt('exec', () => {
  it('executes multiple statements', () => {
    const db = new Database(':memory:')
    db.exec(`
      CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT);
      INSERT INTO t VALUES (1, 'alice');
      INSERT INTO t VALUES (2, 'bob');
    `)
    const rows = db.prepare('SELECT * FROM t ORDER BY id').all()
    expect(rows).toEqual([
      { id: 1, name: 'alice' },
      { id: 2, name: 'bob' },
    ])
    db.close()
  })

  it('throws on invalid SQL', () => {
    const db = new Database(':memory:')
    expect(() => db.exec('INVALID SQL')).toThrow()
    db.close()
  })
})

describeIfBuilt('Statement.run', () => {
  it('returns changes and lastInsertRowid', () => {
    const db = new Database(':memory:')
    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)')
    const result = db.prepare('INSERT INTO t VALUES (?, ?)').run(1, 'hello')
    expect(result.changes).toBe(1)
    expect(result.lastInsertRowid).toBe(1)
    db.close()
  })

  it('supports positional params', () => {
    const db = new Database(':memory:')
    db.exec('CREATE TABLE t (a INTEGER, b TEXT, c REAL)')
    db.prepare('INSERT INTO t VALUES (?, ?, ?)').run(42, 'test', 3.14)
    const row = db.prepare('SELECT * FROM t').get()
    expect(row.a).toBe(42)
    expect(row.b).toBe('test')
    expect(row.c).toBeCloseTo(3.14)
    db.close()
  })

  it('supports named params', () => {
    const db = new Database(':memory:')
    db.exec('CREATE TABLE t (id INTEGER, name TEXT)')
    db.prepare('INSERT INTO t VALUES (@id, @name)').run({ id: 1, name: 'alice' })
    const row = db.prepare('SELECT * FROM t').get()
    expect(row).toEqual({ id: 1, name: 'alice' })
    db.close()
  })

  it('supports named params with $ prefix', () => {
    const db = new Database(':memory:')
    db.exec('CREATE TABLE t (id INTEGER, name TEXT)')
    db.prepare('INSERT INTO t VALUES ($id, $name)').run({ id: 2, name: 'bob' })
    const row = db.prepare('SELECT * FROM t').get()
    expect(row).toEqual({ id: 2, name: 'bob' })
    db.close()
  })

  it('supports null and blob values', () => {
    const db = new Database(':memory:')
    db.exec('CREATE TABLE t (a BLOB, b INTEGER)')
    const buf = Buffer.from([1, 2, 3])
    db.prepare('INSERT INTO t VALUES (?, ?)').run(buf, null)
    const row = db.prepare('SELECT * FROM t').get()
    expect(Buffer.isBuffer(row.a) || row.a instanceof Uint8Array).toBe(true)
    expect(row.b).toBe(null)
    db.close()
  })
})

describeIfBuilt('Statement.get', () => {
  it('returns single row or undefined', () => {
    const db = new Database(':memory:')
    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)')
    db.exec("INSERT INTO t VALUES (1, 'a')")
    expect(db.prepare('SELECT * FROM t WHERE id = ?').get(1)).toEqual({ id: 1, val: 'a' })
    expect(db.prepare('SELECT * FROM t WHERE id = ?').get(999)).toBeUndefined()
    db.close()
  })
})

describeIfBuilt('Statement.all', () => {
  it('returns all rows', () => {
    const db = new Database(':memory:')
    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)')
    db.exec('INSERT INTO t VALUES (1), (2), (3)')
    const rows = db.prepare('SELECT * FROM t ORDER BY id').all()
    expect(rows).toEqual([{ id: 1 }, { id: 2 }, { id: 3 }])
    db.close()
  })
})

describeIfBuilt('Statement.iterate', () => {
  it('yields rows one at a time', () => {
    const db = new Database(':memory:')
    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)')
    db.exec('INSERT INTO t VALUES (1), (2), (3)')
    const ids: number[] = []
    for (const row of db.prepare('SELECT * FROM t ORDER BY id').iterate()) {
      ids.push(row.id)
    }
    expect(ids).toEqual([1, 2, 3])
    db.close()
  })
})

describeIfBuilt('Statement.pluck', () => {
  it('returns first column value only', () => {
    const db = new Database(':memory:')
    db.exec('CREATE TABLE t (id INTEGER, name TEXT)')
    db.exec("INSERT INTO t VALUES (1, 'alice'), (2, 'bob')")
    const names = db.prepare('SELECT name FROM t ORDER BY id').pluck().all()
    expect(names).toEqual(['alice', 'bob'])
    db.close()
  })
})

describeIfBuilt('Statement.raw', () => {
  it('returns arrays instead of objects', () => {
    const db = new Database(':memory:')
    db.exec('CREATE TABLE t (id INTEGER, name TEXT)')
    db.exec("INSERT INTO t VALUES (1, 'alice')")
    const row = db.prepare('SELECT * FROM t').raw().get()
    expect(row).toEqual([1, 'alice'])
    db.close()
  })
})

describeIfBuilt('Statement.expand', () => {
  it('returns objects keyed by table name', () => {
    const db = new Database(':memory:')
    db.exec('CREATE TABLE t (id INTEGER, name TEXT)')
    db.exec("INSERT INTO t VALUES (1, 'alice')")
    const row = db.prepare('SELECT * FROM t').expand().get()
    expect(row).toEqual({ t: { id: 1, name: 'alice' } })
    db.close()
  })
})

describeIfBuilt('Statement.columns', () => {
  it('returns column metadata', () => {
    const db = new Database(':memory:')
    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)')
    const cols = db.prepare('SELECT * FROM t').columns()
    expect(cols).toHaveLength(2)
    expect(cols[0].name).toBe('id')
    expect(cols[1].name).toBe('name')
    db.close()
  })
})

describeIfBuilt('Statement reuse', () => {
  it('can run the same statement multiple times', () => {
    const db = new Database(':memory:')
    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)')
    const stmt = db.prepare('INSERT INTO t VALUES (?, ?)')
    stmt.run(1, 'a')
    stmt.run(2, 'b')
    stmt.run(3, 'c')
    const rows = db.prepare('SELECT * FROM t ORDER BY id').all()
    expect(rows).toHaveLength(3)
    db.close()
  })

  it('can be finalized explicitly', () => {
    const db = new Database(':memory:')
    const stmt = db.prepare('SELECT 1')
    stmt.finalize()
    stmt.finalize()
    expect(() => stmt.get()).toThrow('This statement has been finalized')
    db.close()
  })
})

describeIfBuilt('transaction', () => {
  it('commits on success', () => {
    const db = new Database(':memory:')
    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)')
    const insert = db.transaction((ids: number[]) => {
      const stmt = db.prepare('INSERT INTO t VALUES (?)')
      for (const id of ids) stmt.run(id)
    })
    insert([1, 2, 3])
    expect(db.prepare('SELECT count(*) as c FROM t').get().c).toBe(3)
    db.close()
  })

  it('rolls back on error', () => {
    const db = new Database(':memory:')
    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)')
    const insert = db.transaction((ids: number[]) => {
      const stmt = db.prepare('INSERT INTO t VALUES (?)')
      for (const id of ids) stmt.run(id)
      throw new Error('abort')
    })
    expect(() => insert([1, 2, 3])).toThrow('abort')
    expect(db.prepare('SELECT count(*) as c FROM t').get().c).toBe(0)
    db.close()
  })

  it('inTransaction reflects transaction state', () => {
    const db = new Database(':memory:')
    expect(db.inTransaction).toBe(false)
    db.exec('BEGIN')
    expect(db.inTransaction).toBe(true)
    db.exec('COMMIT')
    expect(db.inTransaction).toBe(false)
    db.close()
  })
})

describeIfBuilt('pragma', () => {
  it('returns pragma values', () => {
    const db = new Database(':memory:')
    const result = db.pragma('journal_mode')
    expect(result).toBeDefined()
    expect(Array.isArray(result) ? result[0].journal_mode : result).toBeDefined()
    db.close()
  })

  it('sets pragma values', () => {
    const db = new Database(':memory:')
    db.pragma('cache_size = 5000')
    const result = db.pragma('cache_size', { simple: true })
    expect(result).toBe(5000)
    db.close()
  })

  it('returns simple pragma value', () => {
    const db = new Database(':memory:')
    const mode = db.pragma('journal_mode', { simple: true })
    expect(typeof mode).toBe('string')
    db.close()
  })
})

describeIfBuilt('custom functions', () => {
  it('registers scalar function', () => {
    const db = new Database(':memory:')
    db.function('double_it', (x: number) => x * 2)
    const result = db.prepare('SELECT double_it(21) as val').get()
    expect(result.val).toBe(42)
    db.close()
  })

  it('handles string return', () => {
    const db = new Database(':memory:')
    db.function('greet', (name: string) => `hello ${name}`)
    const result = db.prepare("SELECT greet('world') as val").get()
    expect(result.val).toBe('hello world')
    db.close()
  })

  it('handles null return', () => {
    const db = new Database(':memory:')
    db.function('nullable', () => null)
    const result = db.prepare('SELECT nullable() as val').get()
    expect(result.val).toBe(null)
    db.close()
  })
})

describeIfBuilt('update hook', () => {
  it('reports each changed row until removed', () => {
    const path = testDb()
    const db = new Database(path)
    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)')
    const seen: unknown[][] = []
    db.updateHook((...change: unknown[]) => seen.push(change))
    db.prepare('INSERT INTO t (v) VALUES (?), (?)').run('a', 'b')
    db.prepare('UPDATE t SET v = ? WHERE id = 2').run('c')
    db.prepare('DELETE FROM t WHERE id > 0').run()
    expect(seen).toEqual([
      [18, 'main', 't', 1],
      [18, 'main', 't', 2],
      [23, 'main', 't', 2],
      [9, 'main', 't', 1],
      [9, 'main', 't', 2],
    ])
    expect(db.filename()).toBe(path)
    db.updateHook(null)
    db.prepare('INSERT INTO t (v) VALUES (?)').run('d')
    expect(seen).toHaveLength(5)
    db.close()
  })
})

describeIfBuilt('aggregate functions', () => {
  it('registers aggregate function', () => {
    const db = new Database(':memory:')
    db.exec('CREATE TABLE t (val INTEGER)')
    db.exec('INSERT INTO t VALUES (1), (2), (3), (4), (5)')
    db.aggregate('sum_squares', {
      start: 0,
      step: (acc: number, val: number) => acc + val * val,
    })
    const result = db.prepare('SELECT sum_squares(val) as ss FROM t').get()
    expect(result.ss).toBe(55) // 1+4+9+16+25
    db.close()
  })
})

describeIfBuilt('file-based database', () => {
  it('persists data across connections', () => {
    const dbPath = testDb()
    const db1 = new Database(dbPath)
    db1.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)')
    db1.exec("INSERT INTO t VALUES (1, 'persisted')")
    db1.close()

    const db2 = new Database(dbPath)
    const row = db2.prepare('SELECT * FROM t WHERE id = 1').get()
    expect(row.val).toBe('persisted')
    db2.close()
  })
})

describeIfBuilt('WAL mode', () => {
  it('can set journal_mode to wal', () => {
    const db = new Database(testDb())
    const result = db.pragma('journal_mode = wal', { simple: true })
    expect(result).toBe('wal')
    db.close()
  })
})

describeIfBuilt('BEGIN CONCURRENT', () => {
  it('supports BEGIN CONCURRENT statement', () => {
    const dbPath = testDb()
    const db = new Database(dbPath)
    // wal2 is required for BEGIN CONCURRENT in bedrock sqlite
    db.pragma('journal_mode = wal2')
    db.exec('CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)')
    db.exec("INSERT INTO t VALUES (1, 'initial')")

    // BEGIN CONCURRENT should not throw
    db.exec('BEGIN CONCURRENT')
    expect(db.inTransaction).toBe(true)
    db.exec("INSERT INTO t VALUES (2, 'concurrent')")
    db.exec('COMMIT')
    expect(db.inTransaction).toBe(false)

    const rows = db.prepare('SELECT * FROM t ORDER BY id').all()
    expect(rows).toHaveLength(2)
    expect(rows[1].val).toBe('concurrent')
    db.close()
  })
})

describeIfBuilt('WAL2 mode', () => {
  it('can set journal_mode to wal2', () => {
    const db = new Database(testDb())
    const result = db.pragma('journal_mode = wal2', { simple: true })
    expect(result).toBe('wal2')
    db.close()
  })

  it('WAL2 persists after reopen', () => {
    const dbPath = testDb()
    const db1 = new Database(dbPath)
    db1.pragma('journal_mode = wal2')
    db1.exec('CREATE TABLE t (id INTEGER PRIMARY KEY)')
    db1.exec('INSERT INTO t VALUES (1)')
    db1.close()

    const db2 = new Database(dbPath)
    const mode = db2.pragma('journal_mode', { simple: true })
    expect(mode).toBe('wal2')
    const rows = db2.prepare('SELECT * FROM t').all()
    expect(rows).toHaveLength(1)
    db2.close()
  })
})

describeIfBuilt('FTS5', () => {
  it('full-text search works', () => {
    const db = new Database(':memory:')
    db.exec(`
      CREATE VIRTUAL TABLE docs USING fts5(title, body);
      INSERT INTO docs VALUES ('hello world', 'this is a test document');
      INSERT INTO docs VALUES ('goodbye world', 'another test document');
    `)
    const results = db.prepare("SELECT * FROM docs WHERE docs MATCH 'hello'").all()
    expect(results).toHaveLength(1)
    expect(results[0].title).toBe('hello world')
    db.close()
  })
})

describeIfBuilt('FTS5 native tokenizers', () => {
  it('segments words and CJK on independent connections and after reopen', () => {
    const filename = testDb()
    const connections = [new Database(filename), new Database(':memory:')]
    try {
      for (const db of connections) {
        db.exec(`
          CREATE VIRTUAL TABLE notes USING fts5(body, tokenize='better_trigram');
          INSERT INTO notes VALUES ('i am a bird 李红');
          CREATE VIRTUAL TABLE terms USING fts5vocab(notes, 'row');
          CREATE VIRTUAL TABLE html_notes USING fts5(body, tokenize='html better_trigram');
          INSERT INTO html_notes VALUES ('<p>i am a bird 李红</p>');
        `)
        expect(db.prepare('SELECT term FROM terms ORDER BY term').pluck().all()).toEqual([
          'a',
          'am',
          'bir',
          'i',
          'ird',
          '李',
          '红',
        ])
        expect(
          db.prepare('SELECT rowid FROM notes WHERE notes MATCH ?').all('a bird')
        ).toEqual([{ rowid: 1 }])
        expect(
          db.prepare('SELECT rowid FROM notes WHERE notes MATCH ?').all('李')
        ).toEqual([{ rowid: 1 }])
        expect(
          db
            .prepare('SELECT rowid FROM html_notes WHERE html_notes MATCH ?')
            .all('a bird')
        ).toEqual([{ rowid: 1 }])
      }
    } finally {
      for (const db of connections) db.close()
    }
    const reopened = new Database(filename)
    try {
      expect(
        reopened.prepare('SELECT rowid FROM notes WHERE notes MATCH ?').all('红')
      ).toEqual([{ rowid: 1 }])
      reopened.prepare('INSERT INTO notes VALUES (?)').run('another bird')
      expect(
        reopened.prepare('SELECT rowid FROM notes WHERE notes MATCH ?').all('bird')
      ).toEqual([{ rowid: 1 }, { rowid: 2 }])
    } finally {
      reopened.close()
    }
  })

  it('chains HTML parsing with real entity, diacritic and CJK tokenization', () => {
    const db = new Database(':memory:')
    try {
      db.exec(`
        CREATE VIRTUAL TABLE notes USING fts5(body, tokenize='html better_trigram remove_diacritics 1');
        CREATE VIRTUAL TABLE terms USING fts5vocab(notes, 'row');
        CREATE VIRTUAL TABLE words USING fts5(body, tokenize='html unicode61');
        CREATE VIRTUAL TABLE vectors USING vec0(embedding float[3]);
      `)
      const html =
        '<p>Caf&eacute; &amp; &#x4E2D;&#x6587;</p><script>secret</script><style>hidden</style>'
      db.prepare('INSERT INTO notes VALUES (?)').run(html)
      db.prepare('INSERT INTO words VALUES (?)').run(html)
      expect(db.prepare('SELECT term FROM terms ORDER BY term').pluck().all()).toEqual([
        '&',
        'afe',
        'caf',
        '中',
        '文',
      ])
      for (const query of ['cafe', '中', '文']) {
        expect(
          db.prepare('SELECT rowid FROM notes WHERE notes MATCH ?').all(query)
        ).toEqual([{ rowid: 1 }])
      }
      for (const query of ['secret', 'hidden', 'amp', 'p']) {
        expect(
          db.prepare('SELECT rowid FROM notes WHERE notes MATCH ?').all(query)
        ).toEqual([])
      }
      expect(
        db.prepare('SELECT rowid FROM words WHERE words MATCH ?').all('cafe')
      ).toEqual([{ rowid: 1 }])
      db.prepare('INSERT INTO vectors(rowid, embedding) VALUES (?, ?)').run(1, '[1,0,0]')
      expect(
        db
          .prepare('SELECT rowid, distance FROM vectors WHERE embedding MATCH ? AND k=1')
          .all('[1,0,0]')
      ).toEqual([{ rowid: 1, distance: 0 }])
      const abort = db.transaction(() => {
        db.prepare('UPDATE notes SET body=? WHERE rowid=1').run('<b>replacement</b>')
        throw new Error('abort HTML update')
      })
      expect(abort).toThrow('abort HTML update')
      expect(
        db.prepare('SELECT rowid FROM notes WHERE notes MATCH ?').all('cafe')
      ).toEqual([{ rowid: 1 }])
      expect(
        db.prepare('SELECT rowid FROM notes WHERE notes MATCH ?').all('replacement')
      ).toEqual([])
    } finally {
      db.close()
    }
  })

  it('returns upstream constructor errors without leaving a table behind', () => {
    const db = new Database(':memory:')
    try {
      for (const tokenizer of [
        'html',
        'html missing',
        'better_trigram missing 1',
        'better_trigram case_sensitive 1 remove_diacritics 1',
      ]) {
        expect(() =>
          db.exec(`CREATE VIRTUAL TABLE bad USING fts5(body, tokenize='${tokenizer}')`)
        ).toThrow('error in tokenizer constructor')
        expect(
          db.prepare("SELECT name FROM sqlite_master WHERE name LIKE 'bad%'").all()
        ).toEqual([])
      }
      db.exec("CREATE VIRTUAL TABLE bad USING fts5(body, tokenize='html better_trigram')")
      db.prepare('INSERT INTO bad VALUES (?)').run('<p>still working</p>')
      expect(
        db.prepare('SELECT rowid FROM bad WHERE bad MATCH ?').all('working')
      ).toEqual([{ rowid: 1 }])
    } finally {
      db.close()
    }
  })
})

describeIfBuilt('JSON functions', () => {
  it('json_extract works', () => {
    const db = new Database(':memory:')
    const result = db.prepare("SELECT json_extract('{\"a\": 42}', '$.a') as val").get()
    expect(result.val).toBe(42)
    db.close()
  })
})

describeIfBuilt('data types', () => {
  it('handles bigint values', () => {
    const db = new Database(':memory:')
    db.exec('CREATE TABLE t (big INTEGER)')
    const big = 9007199254740993n // larger than MAX_SAFE_INTEGER
    db.prepare('INSERT INTO t VALUES (?)').run(big)
    const row = db.prepare('SELECT big FROM t').get()
    expect(row.big).toBe(big)
    db.close()
  })

  it('handles various types', () => {
    const db = new Database(':memory:')
    db.exec('CREATE TABLE t (i INTEGER, r REAL, t TEXT, b BLOB, n)')
    db.prepare('INSERT INTO t VALUES (?, ?, ?, ?, ?)').run(
      42,
      3.14,
      'text',
      Buffer.from([1, 2]),
      null
    )
    const row = db.prepare('SELECT * FROM t').get()
    expect(row.i).toBe(42)
    expect(row.r).toBeCloseTo(3.14)
    expect(row.t).toBe('text')
    expect(row.n).toBe(null)
    db.close()
  })
})

describeIfBuilt('sqlite-vec', () => {
  it('registers vec0 on each connection and finds the nearest vectors', () => {
    for (let connection = 0; connection < 2; connection++) {
      const db = new Database(':memory:')
      try {
        db.exec('CREATE VIRTUAL TABLE vectors USING vec0(embedding float[3])')
        db.prepare('INSERT INTO vectors(rowid, embedding) VALUES (?, ?)').run(
          1,
          '[1,0,0]'
        )
        db.prepare('INSERT INTO vectors(rowid, embedding) VALUES (?, ?)').run(
          2,
          '[2,0,0]'
        )
        db.prepare('INSERT INTO vectors(rowid, embedding) VALUES (?, ?)').run(
          3,
          '[0,3,0]'
        )
        expect(
          db
            .prepare(
              'SELECT rowid, distance FROM vectors WHERE embedding MATCH ? AND k = 2 ORDER BY distance'
            )
            .all('[1,0,0]')
        ).toEqual([
          { rowid: 1, distance: 0 },
          { rowid: 2, distance: 1 },
        ])
      } finally {
        db.close()
      }
    }
  })
})

describeIfBuilt('native backup and session callback ownership', () => {
  it('backs up and transfers native changesets while releasing callbacks and sessions on close', () => {
    const source = new Database(':memory:')
    const target = new Database(':memory:')
    try {
      source.exec('CREATE TABLE t(id INTEGER PRIMARY KEY, value TEXT)')
      source.backupTo(target)
      const events: Array<[number, string, string, number | bigint]> = []
      source.updateHook((...event: [number, string, string, number | bigint]) =>
        events.push(event)
      )
      const session = source.createSession()
      session.attach('t')
      source.exec("INSERT INTO t VALUES(1, 'synthetic')")
      expect(events).toEqual([[18, 'main', 't', 1]])
      const changeset = session.changeset()
      expect(changeset.byteLength).toBeGreaterThan(0)
      target.applyChangeset(changeset)
      expect(target.prepare('SELECT value FROM t').get()).toEqual({ value: 'synthetic' })
      expect(() => target.applyChangeset(changeset)).toThrow()
      target.applyChangeset(changeset, () => 1)
      target.applyChangeset(source.invertChangeset(changeset))
      expect(target.prepare('SELECT count(*) n FROM t').get()).toEqual({ n: 0 })
      source.exec("INSERT INTO t VALUES(9007199254740993, 'large')")
      expect(events.at(-1)?.[3]).toBe(9007199254740993n)
      source.updateHook(null)
      source.exec("UPDATE t SET value='silent' WHERE id=1")
      expect(events).toHaveLength(2)
      source.backupTo(target)
      expect(target.prepare('SELECT value FROM t WHERE id=1').get()).toEqual({
        value: 'silent',
      })
      source.close()
      expect(() => session.changeset()).toThrow()
      session.close()
    } finally {
      source.close()
      target.close()
    }
  })
})
