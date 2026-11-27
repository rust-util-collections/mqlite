"""Run with python3 docs/research/savepoint_model.py (Python 3.10+).

Compare an in-memory undo implementation with full snapshots after every action.
Keys stand for physical (table, key) pairs. Bytes, including b"", are values;
None means the key is absent. This checks logical savepoint behavior only.
"""

from dataclasses import dataclass, field
import random


Key = tuple[str, int]


def assign(data: dict, key: Key, value: bytes | None) -> None:
    if value is None:
        data.pop(key, None)
    else:
        data[key] = value


@dataclass
class Frame:
    name: str
    before: dict[Key, bytes | None] = field(default_factory=dict)


class Undo:
    def __init__(self):
        self.data = {}
        self.frames = []

    def write(self, key, value):
        if self.frames:
            before = self.frames[-1].before
            if key not in before:
                before[key] = self.data.get(key)
        assign(self.data, key, value)

    def save(self, name):
        self.frames.append(Frame(name))

    def finish(self, name, rollback):
        for target in range(len(self.frames) - 1, -1, -1):
            if self.frames[target].name == name:
                break
        else:
            return False

        affected = self.frames[target:]
        if rollback:
            for frame in reversed(affected):
                for key, old_value in reversed(frame.before.items()):
                    assign(self.data, key, old_value)
            del self.frames[target + 1:]
            self.frames[target].before.clear()
        else:
            if target > 0:
                parent = self.frames[target - 1].before
                for frame in affected:  # Oldest before-image wins for each key.
                    for key, old_value in frame.before.items():
                        parent.setdefault(key, old_value)
            del self.frames[target:]
        return True


class Snapshots:
    def __init__(self):
        self.data = {}
        self.marks = []

    def write(self, key, value):
        assign(self.data, key, value)

    def save(self, name):
        self.marks.append((name, self.data.copy()))

    def finish(self, name, rollback):
        names = [entry[0] for entry in self.marks]
        if name not in names:
            return False
        pos = len(names) - 1 - names[::-1].index(name)
        if rollback:
            self.data = self.marks[pos][1].copy()
            self.marks = self.marks[:pos + 1]
        else:
            self.marks = self.marks[:pos]
        return True


def check_examples():
    tx = Undo()
    row, index, catalog = ("rows", 1), ("indexes", 1), ("catalog", 1)
    tx.write(row, b"")
    assert not tx.frames and tx.data == {row: b""}
    tx.save("outer")
    for i in range(1000):
        tx.write(row, str(i).encode())
    assert tx.frames[-1].before == {row: b""}
    tx.save("inner")
    tx.write(row, None)
    tx.write(index, b"new index")
    tx.save("inner")
    tx.write(index, None)
    tx.write(catalog, b"")
    assert tx.finish("inner", rollback=True)  # The latest namesake survives.
    assert tx.data == {index: b"new index"}
    tx.write(index, b"changed again")
    assert tx.finish("inner", rollback=False)
    assert tx.finish("inner", rollback=False)  # Release older namesake into outer.
    assert tx.frames[-1].before == {row: b"", index: None}
    assert tx.finish("outer", rollback=True)
    assert not tx.frames[-1].before and tx.data == {row: b""}
    tx.write(row, None)
    assert tx.finish("outer", rollback=True) and tx.data == {row: b""}
    assert tx.finish("outer", rollback=False) and not tx.frames

    tx.save("outer")
    tx.save("middle")
    tx.write(index, b"middle")
    tx.save("child")
    tx.write(index, b"child")
    tx.write(catalog, b"new")
    assert tx.finish("middle", rollback=False)  # Release two frames at once.
    assert tx.frames[-1].before == {index: None, catalog: None}
    assert tx.finish("outer", rollback=True) and tx.data == {row: b""}


def check_schedule(seed, steps):
    rng = random.Random(seed)
    undo, oracle = Undo(), Snapshots()
    for step in range(steps):
        action = rng.randrange(10)
        name = rng.choice(("a", "b", "c"))
        if action < 5:
            key = (rng.choice(("rows", "indexes", "catalog")), rng.randrange(4))
            value = rng.choice((None, b"", b"a", b"b"))
            undo.write(key, value)
            oracle.write(key, value)
        elif action < 7:
            undo.save(name)
            oracle.save(name)
        else:
            rollback = action < 9
            actual = undo.finish(name, rollback)
            expected = oracle.finish(name, rollback)
            assert actual == expected, (seed, step)
        assert undo.data == oracle.data, (seed, step)
        assert [f.name for f in undo.frames] == [n for n, _ in oracle.marks], (seed, step)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Run without -O to enable assertions.")
    check_examples()
    for seed in range(64):
        check_schedule(seed, 512)
    print("64 x 512 actions matched full snapshots; 1000 hot-key writes used one before-image.")
