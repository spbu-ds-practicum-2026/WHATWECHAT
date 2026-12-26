/*
 * WHATWECHAT — команда /щит: самовосстанавливающиеся сообщения.
 *
 * Текст кодируется в алфавит из 4096 иероглифов (U+4E00..U+5DFF):
 * один иероглиф = один символ поля GF(2^12) = 12 бит.
 * Избыточность — код Рида–Соломона: блок из 8 информационных символов
 * дополняется 12 проверочными, что переносит до 6 искажённых
 * иероглифов в блоке (30%) — восстановление без повторной передачи.
 *
 * Зеркальный прецедент — метод ввода уби (五笔): иероглиф → 4 буквы;
 * здесь выполняется обратное отображение: биты → иероглифы.
 */
(function (global) {
  "use strict";

  const POLY = 0x1053;   // x^12 + x^6 + x^4 + x + 1 — примитивный многочлен GF(2^12)
  const ORDER = 4096, MAX = 4095;
  const K = 8;           // информационных символов в блоке
  const NP = 12;         // проверочных символов (2t)
  const N = K + NP;      // длина кодового блока
  const T = NP / 2;      // исправляемых ошибок в блоке
  const BASE = 0x4e00;   // начало алфавита иероглифов
  const MARK = "盾";      // маркер закодированного сообщения (вне алфавита)

  // ---------- арифметика GF(2^12) ----------

  const EXP = new Uint16Array(ORDER * 2);
  const LOG = new Uint16Array(ORDER);
  (function initTables() {
    let x = 1;
    for (let i = 0; i < MAX; i++) {
      EXP[i] = x;
      LOG[x] = i;
      x <<= 1;
      if (x & ORDER) x ^= POLY;
    }
    for (let i = MAX; i < ORDER * 2; i++) EXP[i] = EXP[i - MAX];
  })();

  const mul = (a, b) => (a === 0 || b === 0 ? 0 : EXP[LOG[a] + LOG[b]]);
  const div = (a, b) => (a === 0 ? 0 : EXP[(LOG[a] + MAX - LOG[b]) % MAX]);

  // многочлены — массивы коэффициентов по убыванию степеней
  function polyMul(p, q) {
    const r = new Array(p.length + q.length - 1).fill(0);
    for (let i = 0; i < p.length; i++)
      for (let j = 0; j < q.length; j++) r[i + j] ^= mul(p[i], q[j]);
    return r;
  }
  function polyEval(p, x) {
    let r = 0;
    for (const c of p) r = mul(r, x) ^ c;
    return r;
  }

  // порождающий многочлен g(x) = ∏ (x − α^i), i = 1..NP
  const G = (function () {
    let g = [1];
    for (let i = 1; i <= NP; i++) g = polyMul(g, [1, EXP[i]]);
    return g;
  })();

  // ---------- кодирование ----------

  function rsEncode(data) {
    const msg = data.concat(new Array(NP).fill(0));
    for (let i = 0; i < K; i++) {
      const coef = msg[i];
      if (coef !== 0)
        for (let j = 1; j < G.length; j++) msg[i + j] ^= mul(G[j], coef);
    }
    return data.concat(msg.slice(K));
  }

  // ---------- декодирование ----------

  function syndromes(cw) {
    const s = [];
    for (let i = 1; i <= NP; i++) s.push(polyEval(cw, EXP[i]));
    return s;
  }

  function berlekampMassey(synd) {
    let C = [1], B = [1], L = 0, m = 1, b = 1;
    for (let n = 0; n < synd.length; n++) {
      let d = synd[n];
      for (let i = 1; i <= L; i++) d ^= mul(C[i], synd[n - i]);
      if (d === 0) { m++; continue; }
      const coef = div(d, b);
      const padded = new Array(Math.max(C.length, B.length + m)).fill(0);
      C.forEach((c, i) => (padded[i] = c));
      for (let i = 0; i < B.length; i++) padded[i + m] ^= mul(coef, B[i]);
      if (2 * L <= n) {
        B = C; b = d; L = n + 1 - L; m = 1;
      } else {
        m++;
      }
      C = padded;
    }
    return C;
  }

  function chienSearch(C) {
    // массив коэффициентов — по убыванию степеней: индекс j ↔ x^(N-1-j);
    // корень локатора при x = α^(N-1-j) указывает на ошибку в позиции j
    const pos = [];
    for (let j = 0; j < N; j++)
      if (polyEval(C, EXP[N - 1 - j]) === 0) pos.push(j);
    return pos;
  }

  // величины ошибок из синдромов (линейная система над GF)
  function solveMagnitudes(synd, pos) {
    const L = pos.length;
    const A = [];
    for (let r = 0; r < L; r++) {
      const row = [];
      for (let c = 0; c < L; c++)
        row.push(EXP[((r + 1) * (N - 1 - pos[c])) % MAX]);
      row.push(synd[r]);
      A.push(row);
    }
    // гауссово исключение
    for (let col = 0; col < L; col++) {
      let pivot = -1;
      for (let r = col; r < L; r++)
        if (A[r][col] !== 0) { pivot = r; break; }
      if (pivot < 0) return null;
      [A[col], A[pivot]] = [A[pivot], A[col]];
      const inv = EXP[(MAX - LOG[A[col][col]]) % MAX];
      for (let c = col; c <= L; c++) A[col][c] = mul(A[col][c], inv);
      for (let r = 0; r < L; r++) {
        if (r === col || A[r][col] === 0) continue;
        const f = A[r][col];
        for (let c = col; c <= L; c++) A[r][c] ^= mul(f, A[col][c]);
      }
    }
    return A.map((row) => row[L]);
  }

  function rsDecode(cw) {
    const synd = syndromes(cw);
    if (synd.every((s) => s === 0)) return cw.slice();
    const C = berlekampMassey(synd);
    const pos = chienSearch(C);
    if (pos.length === 0 || pos.length > T || pos.length !== C.length - 1)
      return null;                       // ошибок больше, чем исправимо
    const mag = solveMagnitudes(synd, pos);
    if (mag === null) return null;
    const out = cw.slice();
    pos.forEach((p, i) => (out[p] ^= mag[i]));
    // контроль: после исправления синдромы обязаны обнулиться
    if (!syndromes(out).every((s) => s === 0)) return null;
    return out;
  }

  // ---------- текст ↔ символы ↔ иероглифы ----------

  function encode(text) {
    const bytes = new TextEncoder().encode(text);
    if (bytes.length === 0 || bytes.length > 0xfff) return null;
    // заголовок: 2 символа — длина исходного текста в байтах
    const symbols = [(bytes.length >> 12) & 0xfff, bytes.length & 0xfff];
    let acc = 0, bits = 0;
    for (const byte of bytes) {
      acc = (acc << 8) | byte;
      bits += 8;
      while (bits >= 12) {
        bits -= 12;
        symbols.push((acc >> bits) & 0xfff);
      }
    }
    if (bits > 0) symbols.push((acc << (12 - bits)) & 0xfff);
    // разбиение на блоки по K символов и RS-кодирование
    let out = MARK;
    for (let i = 0; i < symbols.length; i += K) {
      const block = symbols.slice(i, i + K);
      while (block.length < K) block.push(0);
      const cw = rsEncode(block);
      for (const s of cw) out += String.fromCharCode(BASE + s);
    }
    return out;
  }

  function decode(encoded) {
    if (!encoded.startsWith(MARK) || (encoded.length - 1) % N !== 0) return null;
    const cwAll = [...encoded.slice(1)].map((ch) => ch.charCodeAt(0) - BASE);
    if (cwAll.some((s) => s < 0 || s >= ORDER)) return null;
    let symbols = [];
    for (let i = 0; i < cwAll.length; i += N) {
      const block = rsDecode(cwAll.slice(i, i + N));
      if (block === null) return null;   // блок не восстановился
      symbols = symbols.concat(block.slice(0, K));
    }
    const nbytes = (symbols[0] << 12) | symbols[1];
    const data = symbols.slice(2);
    // символы обратно в байты
    const bytes = [];
    let acc = 0, bits = 0;
    for (const s of data) {
      acc = (acc << 12) | s;
      bits += 12;
      while (bits >= 8 && bytes.length < nbytes) {
        bits -= 8;
        bytes.push((acc >> bits) & 0xff);
      }
      if (bytes.length >= nbytes) break;
    }
    if (bytes.length < nbytes) return null;
    try {
      return new TextDecoder("utf-8", { fatal: true }).decode(new Uint8Array(bytes));
    } catch {
      return null;
    }
  }

  global.Shield = { encode, decode, MARK, T, N, K };
})(typeof window !== "undefined" ? window : globalThis);
