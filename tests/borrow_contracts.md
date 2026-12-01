### Cursor ownership

A prepared handle does not borrow the connection. A cursor does borrow its
executor, and a projected row may borrow the cursor's current data.

```no_run
use mqlite::{Connection, Mode, Result, ValueRef};

fn lookup(conn: &mut Connection) -> Result<()> {
    let stmt = conn.prepare("SELECT id FROM task WHERE id = $1")?;
    let mut tx = conn.transaction(Mode::ReadOnly)?;
    {
        let mut rows = tx.query(&stmt, &[ValueRef::Integer(7)])?;
        if let Some(row) = rows.next_row()? {
            let _saved = row.to_owned();
        }
    }
    tx.commit()
}
```

A borrowed row cannot be used after advancing the same cursor.

```compile_fail
use mqlite::{Result, Rows};

fn advance_while_borrowed(rows: &mut Rows<'_>) -> Result<()> {
    let first = rows.next_row()?;
    let _second = rows.next_row()?;
    drop(first);
    Ok(())
}
```

A transaction cannot be modified while a cursor borrowing it is still in use.

```compile_fail
use mqlite::{Result, Transaction};

fn update_while_scanning(tx: &mut Transaction<'_>) -> Result<()> {
    let mut rows = tx.query("SELECT id FROM task", &[])?;
    tx.execute("DELETE FROM task", &[])?;
    let _ = rows.next_row()?;
    Ok(())
}
```

The same applies to consuming the transaction to commit.

```compile_fail
use mqlite::{Result, Transaction};

fn commit_while_scanning(mut tx: Transaction<'_>) -> Result<()> {
    let mut rows = tx.query("SELECT id FROM task", &[])?;
    tx.commit()?;
    let _ = rows.next_row()?;
    Ok(())
}
```
