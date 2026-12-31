// Minimal in-memory IndexedDB fake for Node regression tests. Supports the
// subset used by IdbStore: open/upgrade, one-store object stores, get/put/add/
// delete/clear, openCursor, serialized transactions with rollback/abort, and
// injectable write failures. No npm dependencies.

function clone(v) {
  return v === undefined ? undefined : structuredClone(v);
}
function later(fn) { queueMicrotask(fn); }

class FakeRequest {
  constructor() {
    this.result = undefined;
    this.error = null;
    this.onsuccess = null;
    this.onerror = null;
  }
}

class FakeStoreDef {
  constructor(name, { keyPath, autoIncrement = false } = {}) {
    this.name = name;
    this.keyPath = keyPath;
    this.autoIncrement = !!autoIncrement;
  }
  createIndex() { /* indexes are not needed by the SDK fake */ }
}

class FakeStateStore {
  constructor(def) {
    this.def = def;
    this.data = new Map();
    this.nextKey = 1;
  }
}

class FakeObjectStore {
  constructor(tx, name) {
    this._tx = tx;
    this.name = name;
  }
  get(key) { return this._tx._request("get", this.name, { key }); }
  put(value) { return this._tx._request("put", this.name, { value }); }
  add(value) { return this._tx._request("add", this.name, { value }); }
  delete(key) { return this._tx._request("delete", this.name, { key }); }
  clear() { return this._tx._request("clear", this.name, {}); }
  openCursor() { return this._tx._request("cursor", this.name, {}); }
}

class FakeTransaction {
  constructor(db, storeNames, mode) {
    this.db = db;
    this.mode = mode;
    this.error = null;
    this.oncomplete = null;
    this.onerror = null;
    this.onabort = null;
    this._ops = [];
    this._running = false;
    this._finished = false;
    this._working = new Map();
    this._next = new Map();
    for (const name of storeNames) {
      const actual = db._state.stores.get(name);
      if (!actual) throw new Error("NotFoundError: " + name);
      const work = new FakeStateStore(actual.def);
      work.nextKey = actual.nextKey;
      for (const [k, v] of actual.data) work.data.set(k, clone(v));
      this._working.set(name, work);
    }
    later(() => this._kick());
  }
  objectStore(name) {
    if (!this._working.has(name)) throw new Error("NotFoundError: " + name);
    return new FakeObjectStore(this, name);
  }
  abort() {
    if (this._finished) return;
    this._finished = true;
    this.error = this.error || new Error("AbortError");
    later(() => { try { this.onabort?.(); } catch { /* ignore */ } });
  }
  _request(type, storeName, args) {
    const req = new FakeRequest();
    if (this._finished) {
      req.error = new Error("TransactionInactiveError");
      later(() => { try { req.onerror?.(); } catch { /* ignore */ } });
      return req;
    }
    this._ops.push({ type, storeName, args, req });
    return req;
  }
  _kick() {
    if (this._running || this._finished) return;
    this._running = true;
    this._run().catch((e) => this._failTx(e, null));
  }
  async _run() {
    while (!this._finished) {
      if (this.error) { this._failTx(this.error, null); return; }
      const op = this._ops.shift();
      if (!op) { this._complete(); return; }
      const work = this._working.get(op.storeName);
      const factory = this.db._factory;
      try {
        if (op.type === "cursor") {
          const keys = [...work.data.keys()].sort(compareKeys);
          for (const key of keys) {
            if (this._finished) return;
            const cursor = {
              key,
              primaryKey: key,
              value: clone(work.data.get(key)),
              continue() { /* advancing is handled by this loop */ },
            };
            const req = op.req;
            req.result = cursor;
            req.onsuccess?.();
          }
          if (this._finished) return;
          op.req.result = null;
          op.req.onsuccess?.();
          continue;
        }
        if (op.type !== "get" && this.mode !== "readwrite") {
          throw new Error("ReadOnlyError");
        }
        if (op.type !== "get" && factory.failWrites(op, op.storeName, op.args)) {
          throw new Error(factory.failWrites(op, op.storeName, op.args));
        }
        if (op.type === "get") {
          op.req.result = clone(work.data.get(op.args.key));
        } else if (op.type === "put" || op.type === "add") {
          const value = clone(op.args.value);
          let key = value[work.def.keyPath];
          if (key === undefined && work.def.autoIncrement) {
            key = work.nextKey++;
            value[work.def.keyPath] = key;
          }
          if (op.type === "add" && work.data.has(key)) {
            const err = new Error("ConstraintError");
            err.name = "ConstraintError";
            throw err;
          }
          if (key === undefined) throw new Error("DataError");
          if (work.def.autoIncrement && typeof key === "number" && key >= work.nextKey) work.nextKey = key + 1;
          work.data.set(key, value);
          op.req.result = key;
        } else if (op.type === "delete") {
          work.data.delete(op.args.key);
          op.req.result = undefined;
        } else if (op.type === "clear") {
          work.data.clear();
          op.req.result = undefined;
        }
        factory.recordOp(op.type, op.storeName, work.data);
        op.req.onsuccess?.();
      } catch (e) {
        this.error = e;
        op.req.error = e;
        try { op.req.onerror?.(); } catch { /* ignore */ }
        if (!this._finished) this._failTx(e, op.req);
        return;
      }
    }
  }
  _complete() {
    if (this._finished) return;
    this._finished = true;
    if (this.mode === "readwrite") {
      for (const [name, work] of this._working) {
        const actual = this.db._state.stores.get(name);
        actual.data = new Map([...work.data].map(([k, v]) => [k, clone(v)]));
        actual.nextKey = work.nextKey;
      }
    }
    try { this.oncomplete?.(); } catch { /* ignore */ }
  }
  _failTx(e, req) {
    if (this._finished) return;
    this._finished = true;
    this.error = e;
    const notify = () => {
      if (req && req.onerror && req.error !== e) {
        req.error = e;
        try { req.onerror?.(); } catch { /* ignore */ }
      }
      try { this.onerror?.(); } catch { /* ignore */ }
      try { this.onabort?.(); } catch { /* ignore */ }
    };
    later(notify);
  }
}

function compareKeys(a, b) {
  if (typeof a === "number" && typeof b === "number") return a - b;
  return String(a) < String(b) ? -1 : String(a) > String(b) ? 1 : 0;
}

export class FakeIndexedDBFactory {
  constructor() {
    this._states = new Map();
    this._openHandles = [];
    this.failOpen = null;
    this.blockOpen = false;
    this.failWrites = () => false;
    this.recordOp = () => {};
    this.stats = { tx: 0, puts: 0, adds: 0, deletes: 0 };
  }
  open(name) {
    const req = new FakeRequest();
    later(() => {
      if (this.blockOpen) {
        req.error = new Error("BlockedError");
        try { req.onblocked?.(); } catch { /* ignore */ }
        return;
      }
      if (this.failOpen) {
        req.error = this.failOpen instanceof Error ? this.failOpen : new Error(String(this.failOpen));
        try { req.onerror?.(); } catch { /* ignore */ }
        return;
      }
      let state = this._states.get(name);
      const needsUpgrade = !state;
      if (!state) { state = { stores: new Map() }; this._states.set(name, state); }
      const db = new FakeDatabase(this, name, state);
      req.result = db;
      if (needsUpgrade) {
        try { req.onupgradeneeded?.(); } catch (e) {
          req.error = e;
          try { req.onerror?.(); } catch { /* ignore */ }
          return;
        }
      }
      this._openHandles.push(db);
      later(() => { try { req.onsuccess?.(); } catch { /* ignore */ } });
    });
    return req;
  }
  deleteDatabase(name) {
    const req = new FakeRequest();
    later(() => { this._states.delete(name); req.result = undefined; req.onsuccess?.(); });
    return req;
  }
  triggerVersionChange() {
    for (const db of this._openHandles) {
      try { db.onversionchange?.(); } catch { /* ignore */ }
    }
  }
  // Test visibility into committed state.
  rawStore(dbName, storeName) {
    const state = this._states.get(dbName);
    if (!state) return null;
    const st = state.stores.get(storeName);
    return st ? st.data : null;
  }
  dbNames() { return [...this._states.keys()]; }
}

class FakeDatabase {
  constructor(factory, name, state) {
    this._factory = factory;
    this.name = name;
    this._state = state;
    this.version = 1;
    this.closed = false;
    this.onversionchange = null;
    this.objectStoreNames = {
      contains: (n) => state.stores.has(n),
    };
  }
  createObjectStore(name, opts = {}) {
    const def = new FakeStoreDef(name, opts);
    if (!this._state.stores.has(name)) this._state.stores.set(name, new FakeStateStore(def));
    return { createIndex() { /* no-op */ } };
  }
  transaction(storeNames, mode = "readonly") {
    this._factory.stats.tx += 1;
    const names = Array.isArray(storeNames) ? storeNames : [storeNames];
    return new FakeTransaction(this, names, mode);
  }
  close() { this.closed = true; }
}
