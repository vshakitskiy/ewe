import ewe/internal/connection
import ewe/internal/http2/connection as http2
import gleam/dict
import gleam/dynamic
import gleam/erlang/process
import gleam/int

// Worker registration ---------------------------------------------------------

pub opaque type Children {
  Children(by_pid: dict.Dict(process.Pid, Child))
}

type Child {
  Running(stream_id: Int)
  Stopping(stream_id: Int, timer: process.Timer)
}

pub fn new() -> Children {
  Children(dict.new())
}

pub fn count(children: Children) -> Int {
  dict.size(children.by_pid)
}

pub fn register(
  children: Children,
  pid: process.Pid,
  stream_id: Int,
) -> Children {
  Children(dict.insert(children.by_pid, pid, Running(stream_id)))
}

// Supervisor queries ----------------------------------------------------------

pub fn handle_supervisor_call(
  children: Children,
  call: dynamic.Dynamic,
) -> Nil {
  use <- reply_to_supervisor_call(call, count(children))
  dict.keys(children.by_pid)
}

@external(erlang, "ewe_ffi", "reply_to_supervisor_call")
fn reply_to_supervisor_call(
  call: dynamic.Dynamic,
  count: Int,
  workers: fn() -> List(process.Pid),
) -> Nil

// Stream resets and worker exits ----------------------------------------------

const worker_grace_ms = 5000

pub fn reset(
  children: Children,
  pid: process.Pid,
  messages: process.Subject(connection.ConnectionMessage),
) -> Children {
  case dict.get(children.by_pid, pid) {
    Ok(Running(stream_id)) -> {
      process.send_abnormal_exit(pid, http2.EweStreamReset)

      let timer =
        process.send_after(
          messages,
          worker_grace_ms,
          connection.Http2KillWorker(pid, stream_id),
        )

      // A reset worker still counts toward the limit until it exits.
      Children(dict.insert(children.by_pid, pid, Stopping(stream_id, timer)))
    }

    Ok(Stopping(..)) | Error(Nil) -> children
  }
}

pub fn kill_if_stopping(
  children: Children,
  pid: process.Pid,
  stream_id: Int,
) -> Nil {
  case dict.get(children.by_pid, pid) {
    Ok(Stopping(id, _timer)) if id == stream_id -> process.kill(pid)
    Ok(_child) | Error(Nil) -> Nil
  }
}

pub fn exited(
  children: Children,
  pid: process.Pid,
) -> Result(#(Children, Int), Nil) {
  case dict.get(children.by_pid, pid) {
    Error(Nil) -> Error(Nil)
    Ok(child) -> {
      case child {
        Running(_stream_id) -> Nil
        Stopping(_stream_id, timer) -> {
          let _cancelled = process.cancel_timer(timer)
          Nil
        }
      }

      Ok(#(Children(dict.delete(children.by_pid, pid)), child.stream_id))
    }
  }
}

// Connection shutdown ---------------------------------------------------------

type ShutdownEvent {
  Exited(process.Pid)
  Message(connection.ConnectionMessage)
}

pub fn terminate(
  children: Children,
  messages: process.Subject(connection.ConnectionMessage),
  deadline: Int,
) -> Nil {
  let deadline = int.min(deadline, connection.monotonic_ms() + worker_grace_ms)
  let selector = process.new_selector() |> process.select_map(messages, Message)

  let selector = {
    use selector, pid, _child <- dict.fold(children.by_pid, selector)
    let monitor = process.monitor(pid)
    process.send_abnormal_exit(pid, http2.EweConnectionClosed)
    process.select_specific_monitor(selector, monitor, fn(_down) { Exited(pid) })
  }

  await_exit(children, selector, deadline)
}

fn await_exit(
  children: Children,
  selector: process.Selector(ShutdownEvent),
  deadline: Int,
) -> Nil {
  let remaining = deadline - connection.monotonic_ms()

  case count(children), remaining {
    0, _remaining -> Nil
    _count, remaining if remaining <= 0 -> kill_remaining(children)
    _count, remaining ->
      case process.selector_receive(selector, remaining) {
        Ok(Exited(pid)) ->
          await_exit(
            Children(dict.delete(children.by_pid, pid)),
            selector,
            deadline,
          )
        Ok(Message(connection.Http2KillWorker(pid, stream_id))) -> {
          kill_if_stopping(children, pid, stream_id)
          await_exit(children, selector, deadline)
        }
        Ok(Message(_message)) -> await_exit(children, selector, deadline)
        Error(Nil) -> kill_remaining(children)
      }
  }
}

fn kill_remaining(children: Children) -> Nil {
  use pid, _child <- dict.each(children.by_pid)
  process.kill(pid)
}
