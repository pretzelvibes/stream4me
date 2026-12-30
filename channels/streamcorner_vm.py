# -*- coding: utf-8 -*-
"""Minimal pure-Python WebAssembly (MVP) interpreter.

Only what corner.wasm needs, but written as a general MVP interpreter:
sections 1-11, i32/i64/f32/f64 locals & globals, linear memory, calls,
structured control flow, br/br_table, and the standard numeric opcodes.

Python 3 only. No third-party dependencies.
"""

import struct

M32 = 0xffffffff
M64 = 0xffffffffffffffff

_f32 = struct.Struct('<f')
_f64 = struct.Struct('<d')
_u32 = struct.Struct('<I')
_u64 = struct.Struct('<Q')
_i32 = struct.Struct('<i')
_i64 = struct.Struct('<q')
_u16 = struct.Struct('<H')


def _s32(v):
    v &= M32
    return v - 0x100000000 if v & 0x80000000 else v


def _s64(v):
    v &= M64
    return v - 0x10000000000000000 if v & 0x8000000000000000 else v


def _rotl32(v, n):
    v &= M32
    return ((v << n) | (v >> (32 - n))) & M32


def _rotr32(v, n):
    v &= M32
    return ((v >> n) | (v << (32 - n))) & M32


def _rotl64(v, n):
    v &= M64
    return ((v << n) | (v >> (64 - n))) & M64


def _rotr64(v, n):
    v &= M64
    return ((v >> n) | (v << (64 - n))) & M64


def _uleb(data, p):
    result = 0
    shift = 0
    while True:
        b = data[p]
        p += 1
        result |= (b & 0x7f) << shift
        if not (b & 0x80):
            return result, p
        shift += 7


def _sleb(data, p):
    result = 0
    shift = 0
    while True:
        b = data[p]
        p += 1
        result |= (b & 0x7f) << shift
        shift += 7
        if not (b & 0x80):
            if b & 0x40:
                result -= (1 << shift)
            return result, p


def _name(data, p):
    n, p = _uleb(data, p)
    return data[p:p + n].decode('utf-8', 'replace'), p + n


class Trap(Exception):
    pass


# ---------------------------------------------------------------- decoding

class Func(object):
    __slots__ = ('type', 'locals', 'code', 'jumps', 'nlocals', 'param_types')

    def __init__(self, type_, locals_, code, jumps, param_types):
        self.type = type_
        self.locals = locals_
        self.code = code
        self.jumps = jumps
        self.nlocals = sum(c for t, c in locals_)
        self.param_types = param_types


class Module(object):
    def __init__(self, data):
        self.types = []
        self.imports = []
        self.func_types = []
        self.funcs = []
        self.table = []
        self.mem_min = 0
        self.mem_max = None
        self.globals = []
        self.global_inits = []
        self.exports = {}
        self.data = []
        self.elem = []
        self.start = None
        self.memory = None
        self._parse(data)

    def _parse(self, data):
        assert data[:4] == b'\x00asm', 'not a wasm module'
        p = 8
        code_entries = None
        while p < len(data):
            sid = data[p]
            p += 1
            size, p = _uleb(data, p)
            body = data[p:p + size]
            p += size
            if sid == 1:
                self._parse_types(body)
            elif sid == 2:
                self._parse_imports(body)
            elif sid == 3:
                q = 0
                n, q = _uleb(body, q)
                for _ in range(n):
                    v, q = _uleb(body, q)
                    self.func_types.append(v)
            elif sid == 4:
                self._parse_table(body)
            elif sid == 5:
                q = 0
                n, q = _uleb(body, q)
                for _ in range(n):
                    flags, q = _uleb(body, q)
                    mn, q = _uleb(body, q)
                    self.mem_min = mn
                    if flags & 1:
                        mx, q = _uleb(body, q)
                        self.mem_max = mx
            elif sid == 6:
                self._parse_globals(body)
            elif sid == 7:
                self._parse_exports(body)
            elif sid == 8:
                v, _ = _uleb(body, 0)
                self.start = v
            elif sid == 9:
                self._parse_elem(body)
            elif sid == 10:
                code_entries = body
            elif sid == 11:
                self._parse_data(body)

        if code_entries is not None:
            self._parse_code(code_entries)
        self.memory = bytearray(self.mem_min * 65536)

    def _parse_types(self, body):
        q = 0
        n, q = _uleb(body, q)
        for _ in range(n):
            assert body[q] == 0x60
            q += 1
            np_, q = _uleb(body, q)
            params = list(body[q:q + np_])
            q += np_
            nr, q = _uleb(body, q)
            results = list(body[q:q + nr])
            q += nr
            self.types.append((params, results))

    def _parse_imports(self, body):
        q = 0
        n, q = _uleb(body, q)
        for _ in range(n):
            mod, q = _name(body, q)
            fld, q = _name(body, q)
            kind = body[q]
            q += 1
            if kind == 0:
                ti, q = _uleb(body, q)
                self.imports.append((mod, fld, 'func', ti))
                self.func_types.append(ti)
            elif kind == 1:  # table
                et = body[q]
                q += 1
                flags, q = _uleb(body, q)
                mn, q = _uleb(body, q)
                if flags & 1:
                    mx, q = _uleb(body, q)
            elif kind == 2:  # memory
                flags, q = _uleb(body, q)
                mn, q = _uleb(body, q)
                self.mem_min = mn
                if flags & 1:
                    mx, q = _uleb(body, q)
            elif kind == 3:  # global
                t = body[q]
                m = body[q + 1]
                q += 2
                self.globals.append([t, m, 0])
                self.global_inits.append(None)

    def _parse_table(self, body):
        q = 0
        n, q = _uleb(body, q)
        for _ in range(n):
            et = body[q]
            q += 1
            flags, q = _uleb(body, q)
            mn, q = _uleb(body, q)
            if flags & 1:
                mx, q = _uleb(body, q)
            self.table = [None] * mn

    def _parse_globals(self, body):
        q = 0
        n, q = _uleb(body, q)
        for _ in range(n):
            t = body[q]
            m = body[q + 1]
            q += 2
            # init expr
            val, q = self._const_expr(body, q)
            self.globals.append([t, m, val])
            self.global_inits.append((t, m, val))

    def _const_expr(self, body, q):
        op = body[q]
        q += 1
        if op == 0x41:
            v, q = _sleb(body, q)
            v &= M32
        elif op == 0x42:
            v, q = _sleb(body, q)
            v &= M64
        elif op == 0x43:
            v = _u32.unpack(body[q:q + 4])[0]
            q += 4
        elif op == 0x44:
            v = _u64.unpack(body[q:q + 8])[0]
            q += 8
        elif op == 0x23:
            idx, q = _uleb(body, q)
            v = self.globals[idx][2]
        else:
            raise Trap('bad const expr 0x%02x' % op)
        if body[q] != 0x0b:
            raise Trap('const expr not terminated')
        return v, q + 1

    def _parse_exports(self, body):
        q = 0
        n, q = _uleb(body, q)
        for _ in range(n):
            nm, q = _name(body, q)
            kind = body[q]
            q += 1
            idx, q = _uleb(body, q)
            self.exports[nm] = (kind, idx)

    def _parse_elem(self, body):
        q = 0
        n, q = _uleb(body, q)
        for _ in range(n):
            flags, q = _uleb(body, q)
            if flags == 0:
                off, q = self._const_expr(body, q)
                cnt, q = _uleb(body, q)
                idxs = []
                for _ in range(cnt):
                    v, q = _uleb(body, q)
                    idxs.append(v)
                self.elem.append((off, idxs))
            else:
                raise Trap('unsupported elem flags %d' % flags)

    def _parse_data(self, body):
        q = 0
        n, q = _uleb(body, q)
        for _ in range(n):
            flags, q = _uleb(body, q)
            if flags == 0:
                off, q = self._const_expr(body, q)
            elif flags == 1:
                off = -1
            elif flags == 2:
                midx, q = _uleb(body, q)
                off, q = self._const_expr(body, q)
            else:
                raise Trap('unsupported data flags %d' % flags)
            ln, q = _uleb(body, q)
            chunk = body[q:q + ln]
            q += ln
            self.data.append((off, chunk))

    def _parse_code(self, body):
        q = 0
        n, q = _uleb(body, q)
        for i in range(n):
            blen, q = _uleb(body, q)
            fbody = body[q:q + blen]
            q += blen
            ftype = self.func_types[len(self.imports) + i]
            params, results = self.types[ftype]
            code, jumps, locals_ = decode_body(fbody, self.types)
            self._fuse_block_runs(code)
            self.funcs.append(Func(ftype, locals_, code, jumps, params))

    @staticmethod
    def _fuse_block_runs(code):
        """Marca i run consecutivi di `block` per push multiplo.

        Il codice generato dai compilatori contiene spesso decine di `block`
        annidati e vuoti consecutivi (switch compilati). Eseguirli uno per uno
        costa un dispatch per livello; qui il primo block porta con se' i dati
        di tutti i livelli del run, che vengono aperti in una sola passata.
        I frame restano uno per livello, quindi profondita' dei br e semantica
        non cambiano.
        """
        i = 0
        size = len(code)
        while i < size:
            if code[i][0] != 0x02:
                i += 1
                continue
            j = i
            while j < size and code[j][0] == 0x02:
                j += 1
            ln = j - i
            code[i].append((ln, [(code[k][2], code[k][4]) for k in range(i, j)])
                           if ln > 1 else None)
            i = j


BLOCK_OPS = (0x02, 0x03, 0x04)


def decode_body(fbody, types):
    """Decode a function body into a flat instruction list + jump table."""
    q = 0
    nl, q = _uleb(fbody, q)
    locals_ = []
    for _ in range(nl):
        c, q = _uleb(fbody, q)
        t = fbody[q]
        q += 1
        locals_.append((t, c))

    code = []
    stack = []  # indices into code of open block/loop/if
    while q < len(fbody):
        op = fbody[q]
        q += 1
        if op in BLOCK_OPS:
            bt = fbody[q]
            q += 1
            if bt == 0x40:
                bt = None
            elif bt in (0x7f, 0x7e, 0x7d, 0x7c):
                bt = (bt,)
            else:
                v, q = _sleb(fbody, q - 1)
                bt = ('t', v)
            # L'arity del blocco dipende solo dal suo tipo: precalcolarla qui
            # evita una chiamata a metodo per ogni esecuzione di block/loop/if.
            if bt is None:
                arity = 0
            elif bt[0] == 't':
                arity = len(types[bt[1]][1])
            else:
                arity = 1
            code.append([op, bt, None, None, arity])
            stack.append(len(code) - 1)
        elif op == 0x0b:  # end
            code.append([op])
            if stack:
                code[stack.pop()][2] = len(code) - 1
        elif op == 0x05:  # else
            code.append([op])
            if not stack:
                raise Trap('else without if')
            code[stack[-1]][3] = len(code) - 1
        elif op in (0x0c, 0x0d):
            v, q = _uleb(fbody, q)
            code.append((op, v))
        elif op == 0x0e:
            cnt, q = _uleb(fbody, q)
            targets = []
            for _ in range(cnt + 1):
                v, q = _uleb(fbody, q)
                targets.append(v)
            code.append((op, targets))
        elif op in (0x10, 0x20, 0x21, 0x22, 0x23, 0x24, 0x25, 0x26):
            v, q = _uleb(fbody, q)
            code.append((op, v))
        elif op == 0x11:
            v, q = _uleb(fbody, q)
            v2, q = _uleb(fbody, q)
            code.append((op, v, v2))
        elif 0x28 <= op <= 0x3e:
            a, q = _uleb(fbody, q)
            o, q = _uleb(fbody, q)
            code.append((op, o))
        elif op == 0xfc:
            sub, q = _uleb(fbody, q)
            if sub == 8:  # memory.init dataidx, memidx
                a, q = _uleb(fbody, q)
                q += 1
                code.append((op, sub, a))
            elif sub == 9:  # data.drop
                a, q = _uleb(fbody, q)
                code.append((op, sub, a))
            elif sub == 10:  # memory.copy memidx, memidx
                q += 2
                code.append((op, sub))
            elif sub == 11:  # memory.fill memidx
                q += 1
                code.append((op, sub))
            elif sub in (12, 14):  # table.init / table.copy
                a, q = _uleb(fbody, q)
                b, q = _uleb(fbody, q)
                code.append((op, sub, a, b))
            elif sub in (13, 15, 16, 17):
                a, q = _uleb(fbody, q)
                code.append((op, sub, a))
            else:
                code.append((op, sub))
        elif op in (0x3f, 0x40):
            v, q = _uleb(fbody, q)
            code.append((op, v))
        elif op == 0x41:
            v, q = _sleb(fbody, q)
            code.append((op, v & M32))
        elif op == 0x42:
            v, q = _sleb(fbody, q)
            code.append((op, v & M64))
        elif op == 0x43:
            code.append((op, _u32.unpack(fbody[q:q + 4])[0]))
            q += 4
        elif op == 0x44:
            code.append((op, _u64.unpack(fbody[q:q + 8])[0]))
            q += 8
        else:
            code.append((op,))
    return code, None, locals_


class Instance(object):
    def __init__(self, module, imports=None):
        self.module = module
        self.memory = bytearray(module.memory)
        self.globals = [list(g) for g in module.globals]
        self.table = list(module.table)
        for data in module.data:
            off, chunk = data
            if off >= 0:
                end = off + len(chunk)
                if end > len(self.memory):
                    raise Trap('data segment out of range')
                self.memory[off:end] = chunk
        for off, idxs in module.elem:
            for i, fi in enumerate(idxs):
                self.table[off + i] = fi
        self.imports = imports or {}
        self.call_depth = 0
        self.max_depth = 200
        # Attributi caldi usati ad ogni istruzione: tenerli qui evita catene
        # di accesso self.module.* dentro _exec/invoke.
        self._nimp = len(module.imports)
        self._funcs = module.funcs
        self._types = module.types
        self._func_types = module.func_types

    # -- memory helpers
    def _grow_memory(self, delta):
        old = len(self.memory) // 65536
        if delta == 0:
            return old
        new = old + delta
        if self.module.mem_max is not None and new > self.module.mem_max:
            return -1
        self.memory.extend(b'\x00' * (delta * 65536))
        return old

    def call_export(self, name, *args):
        kind, idx = self.module.exports[name]
        if kind != 0:
            raise Trap('export %r is not a function' % name)
        return self.invoke(idx, list(args))

    def invoke(self, idx, args):
        self.call_depth += 1
        if self.call_depth > self.max_depth:
            raise Trap('call stack exhausted')
        try:
            nimp = self._nimp
            if idx < nimp:
                mod, fld, kind, ti = self.module.imports[idx]
                fn = self.imports.get((mod, fld))
                if fn is None:
                    raise Trap('missing import %s.%s' % (mod, fld))
                return fn(*args)
            return self._exec(self._funcs[idx - nimp], args)
        finally:
            self.call_depth -= 1

    def _exec(self, f, args):
        mem = self.memory
        code = f.code
        stack = []
        push = stack.append
        pop = stack.pop
        # locals
        loc = list(args)
        for t, c in f.locals:
            loc.extend([0] * c)

        # control frames: [kind, start_pc, end_pc, else_pc, stack_height, arity]
        types = self._types
        globals_ = self.globals
        results = types[f.type][1]
        frames = [[0, 0, len(code) - 1, None, 0, len(results)]]
        pc = 0
        n = len(code)
        while pc < n:
            ins = code[pc]
            op = ins[0]
            pc += 1

            if op == 0x02:  # block (eventuale run di block consecutivi)
                run = ins[5]
                if run is not None:
                    ln, levels = run
                    h = len(stack)
                    frames.extend([[0x02, pc, ep, None, h, ar]
                                   for ep, ar in levels])
                    pc += ln - 1
                else:
                    frames.append([op, pc, ins[2], None, len(stack), ins[4]])
            elif op == 0x03:  # loop
                frames.append([op, pc, ins[2], None, len(stack), ins[4]])
            elif op == 0x20:  # local.get
                push(loc[ins[1]])
            elif op == 0x41:  # i32.const
                push(ins[1])
            elif op == 0x6a:  # i32.add
                b = pop()
                a = pop()
                push((a + b) & M32)
            elif op == 0x22:  # local.tee
                loc[ins[1]] = stack[-1]
            elif op == 0x21:  # local.set
                loc[ins[1]] = pop()
            elif op == 0x6b:  # i32.sub
                b = pop()
                a = pop()
                push((a - b) & M32)
            elif op == 0x28:  # i32.load
                a = pop() + ins[1]
                push(_u32.unpack_from(mem, a)[0])
            elif op == 0x73:  # i32.xor
                b = pop()
                a = pop()
                push(a ^ b)
            elif op == 0x0c:  # br
                pc, frames = self._branch(frames, ins[1], stack, pc)
            elif op == 0x0e:  # br_table
                i = pop()
                targets = ins[1]
                if i >= len(targets) - 1:
                    i = len(targets) - 1
                pc, frames = self._branch(frames, targets[i], stack, pc)
            elif op == 0x2c:  # i32.load8_s
                v = mem[pop() + ins[1]]
                push(v - 256 if v & 0x80 else v)
            elif op == 0x2d:  # i32.load8_u
                push(mem[pop() + ins[1]])
            elif op == 0x31:  # i32.load16_s
                a = pop() + ins[1]
                v = mem[a] | (mem[a + 1] << 8)
                push(v - 65536 if v & 0x8000 else v)
            elif op == 0x33:  # i32.load16_u
                a = pop() + ins[1]
                push(mem[a] | (mem[a + 1] << 8))
            elif op == 0xc0:  # i32.extend8_s
                v = pop() & 0xff
                push((v - 256 if v & 0x80 else v) & M32)
            elif op == 0x36:  # i32.store
                v = pop()
                a = pop() + ins[1]
                mem[a:a + 4] = _u32.pack(v & M32)
            elif op == 0x77:  # i32.rotl
                b = pop()
                a = pop()
                push(_rotl32(a, b & 31))
            elif op == 0x3a:  # i32.store8
                v = pop()
                a = pop() + ins[1]
                mem[a] = v & 0xff
            elif op == 0x7c:  # i64.add
                b = pop()
                a = pop()
                push((a + b) & M64)
            elif op == 0x7e:  # i64.mul
                b = pop()
                a = pop()
                push((a * b) & M64)
            elif op == 0x0d:  # br_if
                if pop() != 0:
                    pc, frames = self._branch(frames, ins[1], stack, pc)
            elif op == 0x42:  # i64.const
                push(ins[1])
            elif op == 0x6c:  # i32.mul
                b = pop()
                a = pop()
                push((a * b) & M32)
            elif op == 0xad:  # i64.extend_i32_u
                push(pop() & M64)
            elif op == 0x88:  # i64.shr_u
                b = pop()
                a = pop()
                push((a >> (b & 63)) & M64)
            elif op == 0x47:  # i32.ne
                b = pop()
                a = pop()
                push(1 if a != b else 0)
            elif op == 0xa7:  # i32.wrap_i64
                push(pop() & M32)
            elif op == 0x48:  # i32.lt_s
                b = pop()
                a = pop()
                push(1 if _s32(a) < _s32(b) else 0)
            elif op == 0x6d:  # i32.div_s
                b = _s32(pop())
                a = _s32(pop())
                q = abs(a) // abs(b) if b else 0
                push((q if (a >= 0) == (b >= 0) else -q) & M32)
            elif op == 0x6e:  # i32.div_u
                b = pop()
                a = pop()
                push((a // b) & M32)
            elif op == 0x6f:  # i32.rem_s
                b = _s32(pop())
                a = _s32(pop())
                r = abs(a) % abs(b)
                push((r if a >= 0 else -r) & M32)
            elif op == 0x70:  # i32.rem_u
                b = pop()
                a = pop()
                push((a % b) & M32)
            elif op == 0x74:  # i32.shl
                b = pop()
                a = pop()
                push((a << (b & 31)) & M32)
            elif op == 0x75:  # i32.shr_s
                b = pop()
                a = _s32(pop())
                push((a >> (b & 31)) & M32)
            elif op == 0x76:  # i32.shr_u
                b = pop()
                a = pop()
                push((a >> (b & 31)) & M32)
            elif op == 0x78:  # i32.rotr
                b = pop()
                a = pop()
                push(_rotr32(a, b & 31))
            elif op == 0x29:  # i64.load
                a = pop() + ins[1]
                push(_u64.unpack_from(mem, a)[0])
            elif op == 0x35:  # i64.load32_u
                a = pop() + ins[1]
                push(_u32.unpack_from(mem, a)[0])
            elif op == 0x37:  # i64.store
                v = pop()
                a = pop() + ins[1]
                mem[a:a + 8] = _u64.pack(v & M64)
            elif op == 0x3e:  # i64.store32
                v = pop()
                a = pop() + ins[1]
                mem[a:a + 4] = _u32.pack(v & M32)
            elif op == 0x45:  # i32.eqz
                push(1 if pop() == 0 else 0)
            elif op == 0x46:  # i32.eq
                b = pop()
                a = pop()
                push(1 if a == b else 0)
            elif op == 0x49:  # i32.lt_u
                b = pop()
                a = pop()
                push(1 if a < b else 0)
            elif op == 0x4a:  # i32.gt_s
                b = pop()
                a = pop()
                push(1 if _s32(a) > _s32(b) else 0)
            elif op == 0x4b:  # i32.gt_u
                b = pop()
                a = pop()
                push(1 if a > b else 0)
            elif op == 0x4c:  # i32.le_s
                b = pop()
                a = pop()
                push(1 if _s32(a) <= _s32(b) else 0)
            elif op == 0x4d:  # i32.le_u
                b = pop()
                a = pop()
                push(1 if a <= b else 0)
            elif op == 0x4e:  # i32.ge_s
                b = pop()
                a = pop()
                push(1 if _s32(a) >= _s32(b) else 0)
            elif op == 0x4f:  # i32.ge_u
                b = pop()
                a = pop()
                push(1 if a >= b else 0)
            elif op == 0x50:  # i64.eqz
                push(1 if pop() == 0 else 0)
            elif op == 0x51:  # i64.eq
                b = pop()
                a = pop()
                push(1 if a == b else 0)
            elif op == 0x52:  # i64.ne
                b = pop()
                a = pop()
                push(1 if a != b else 0)
            elif op == 0x53:  # i64.lt_s
                b = pop()
                a = pop()
                push(1 if _s64(a) < _s64(b) else 0)
            elif op == 0x54:  # i64.lt_u
                b = pop()
                a = pop()
                push(1 if a < b else 0)
            elif op == 0x55:  # i64.gt_s
                b = pop()
                a = pop()
                push(1 if _s64(a) > _s64(b) else 0)
            elif op == 0x56:  # i64.gt_u
                b = pop()
                a = pop()
                push(1 if a > b else 0)
            elif op == 0x57:  # i64.le_s
                b = pop()
                a = pop()
                push(1 if _s64(a) <= _s64(b) else 0)
            elif op == 0x58:  # i64.le_u
                b = pop()
                a = pop()
                push(1 if a <= b else 0)
            elif op == 0x59:  # i64.ge_s
                b = pop()
                a = pop()
                push(1 if _s64(a) >= _s64(b) else 0)
            elif op == 0x5a:  # i64.ge_u
                b = pop()
                a = pop()
                push(1 if a >= b else 0)
            elif op == 0x67:  # i32.clz
                v = pop() & M32
                push(32 - len(bin(v)) + 2 if v else 32)
            elif op == 0x68:  # i32.ctz
                v = pop() & M32
                push(32 if not v else (v & -v).bit_length() - 1)
            elif op == 0x69:  # i32.popcnt  (unused)
                push(bin(pop()).count('1'))
            elif op == 0x79:  # i64.clz
                v = pop() & M64
                push(64 - (len(bin(v)) - 2) if v else 64)
            elif op == 0x7a:  # i64.ctz
                v = pop() & M64
                push(64 if not v else (v & -v).bit_length() - 1)
            elif op == 0x7b:  # i64.popcnt
                push(bin(pop() & M64).count('1'))
            elif op == 0x7d:  # i64.sub
                b = pop()
                a = pop()
                push((a - b) & M64)
            elif op == 0x7f:  # i64.div_s
                b = _s64(pop())
                a = _s64(pop())
                q = abs(a) // abs(b)
                push((q if (a >= 0) == (b >= 0) else -q) & M64)
            elif op == 0x80:  # i64.div_u
                b = pop()
                a = pop()
                push((a // b) & M64)
            elif op == 0x81:  # i64.rem_s
                b = _s64(pop())
                a = _s64(pop())
                r = abs(a) % abs(b)
                push((r if a >= 0 else -r) & M64)
            elif op == 0x82:  # i64.rem_u
                b = pop()
                a = pop()
                push((a % b) & M64)
            elif op == 0x83:  # i64.and
                b = pop()
                a = pop()
                push(a & b)
            elif op == 0x84:  # i64.or
                b = pop()
                a = pop()
                push(a | b)
            elif op == 0x85:  # i64.xor
                b = pop()
                a = pop()
                push(a ^ b)
            elif op == 0x86:  # i64.shl
                b = pop()
                a = pop()
                push((a << (b & 63)) & M64)
            elif op == 0x87:  # i64.shr_s
                b = pop()
                a = _s64(pop())
                push((a >> (b & 63)) & M64)
            elif op == 0x89:  # i64.rotl
                b = pop()
                a = pop()
                push(_rotl64(a, b & 63))
            elif op == 0x8a:  # i64.rotr
                b = pop()
                a = pop()
                push(_rotr64(a, b & 63))
            elif op == 0x04:  # if
                c = pop()
                ar = ins[4]
                if c:
                    frames.append([op, pc, ins[2], ins[3], len(stack), ar])
                else:
                    if ins[3] is not None:
                        frames.append([op, ins[3] + 1, ins[2], ins[3], len(stack), ar])
                        pc = ins[3] + 1
                    else:
                        frames.append([op, pc, ins[2], None, len(stack), ar])
                        pc = ins[2]
            elif op == 0x05:  # else (fallthrough from the then-branch)
                pc = frames[-1][2]
            elif op == 0x0b:  # end
                fr = frames.pop()
                keep = fr[4] + fr[5]
                if len(stack) > keep:
                    del stack[keep:]
            elif op == 0x10:  # call
                ti = self._func_types[ins[1]]
                params, rtypes = types[ti]
                cnt = len(params)
                if cnt:
                    cargs = stack[-cnt:]
                    del stack[-cnt:]
                else:
                    cargs = []
                r = self.invoke(ins[1], cargs)
                if rtypes:
                    push(r if r is not None else 0)
            elif op == 0x11:  # call_indirect
                table = self.table
                ti = table[pop()]
                ftypes = self.module.func_types
                if ftypes[ti] != ins[1]:
                    raise Trap('indirect call type mismatch')
                params, rtypes = types[ins[1]]
                cnt = len(params)
                if cnt:
                    cargs = stack[-cnt:]
                    del stack[-cnt:]
                else:
                    cargs = []
                r = self.invoke(ti, cargs)
                if rtypes:
                    push(r if r is not None else 0)
            elif op == 0x1a:  # drop
                pop()
            elif op == 0x1b:  # select
                c = pop()
                b = pop()
                a = pop()
                push(a if c else b)
            elif op == 0x23:  # global.get
                push(globals_[ins[1]][2])
            elif op == 0x24:  # global.set
                globals_[ins[1]][2] = pop()
            elif op == 0x3f:  # memory.size
                push(len(mem) // 65536)
            elif op == 0x40:  # memory.grow
                r = self._grow_memory(pop())
                mem = self.memory
                push(r & M32)
            elif op == 0xfc:  # prefisso: saturating trunc / bulk memory
                sub = ins[1]
                if sub in (0, 1, 2, 3, 4, 5, 6, 7):
                    if sub < 4:
                        v = _f32.unpack(_u32.pack(pop() & M32))[0]
                        signed = (sub & 1) == 0
                        bits = 32
                    else:
                        v = _f64.unpack(_u64.pack(pop() & M64))[0]
                        signed = (sub & 1) == 0
                        bits = 64
                    if v != v:
                        r = 0
                    else:
                        if bits == 32:
                            lo, hi = (-0x80000000, 0x7fffffff) if signed else (0, 0xffffffff)
                        else:
                            lo, hi = (-0x8000000000000000, 0x7fffffffffffffff) if signed else (0, 0xffffffffffffffff)
                        if v <= lo:
                            r = lo
                        elif v >= hi:
                            r = hi
                        else:
                            r = int(v)
                        r &= M32 if bits == 32 else M64
                    push(r)
                elif sub == 10:  # memory.copy
                    cnt = pop()
                    src = pop()
                    dst = pop()
                    if cnt:
                        mem[dst:dst + cnt] = bytes(mem[src:src + cnt])
                elif sub == 11:  # memory.fill
                    cnt = pop()
                    val = pop() & 0xff
                    dst = pop()
                    if cnt:
                        mem[dst:dst + cnt] = bytes([val]) * cnt
                else:
                    raise Trap('unimplemented 0xfc subopcode %d' % sub)
            elif op == 0x00:  # unreachable
                raise Trap('unreachable executed')
            elif op == 0x0f:  # return
                break
            elif op == 0xac:  # i64.extend_i32_s
                push(_s32(pop()) & M64)
            elif op == 0x71:  # i32.and
                b = pop()
                a = pop()
                push(a & b)
            elif op == 0x72:  # i32.or
                b = pop()
                a = pop()
                push(a | b)
            else:
                raise Trap('unimplemented opcode 0x%02x at %d' % (op, pc - 1))

        if not results:
            return None
        if len(results) == 1:
            return stack[-1] if stack else 0
        return stack[-len(results):]

    def _func_type(self, idx):
        return self.module.func_types[idx]

    @staticmethod
    def _branch(frames, depth, stack, pc):
        if depth >= len(frames):
            raise Trap('branch depth out of range')
        target = frames[len(frames) - 1 - depth]
        keep = target[4] + target[5]
        if len(stack) > keep:
            del stack[keep:]
        if target[0] == 0x03:  # loop: keep frame, jump to its body
            del frames[len(frames) - depth:]
            return target[1], frames
        del frames[len(frames) - 1 - depth:]
        return target[2] + 1, frames


def load(data, imports=None):
    return Instance(Module(data), imports)
