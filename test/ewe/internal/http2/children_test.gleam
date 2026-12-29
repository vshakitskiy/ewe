import ewe/internal/http2/children
import gleam/erlang/process
import gleam/function

pub fn worker_exit_releases_admission_slot_once_test() -> Nil {
  let pid = process.self()
  let workers = children.new() |> children.register(pid, 1)

  assert children.count(workers) == 1

  let assert Ok(#(workers, 1)) = children.exited(workers, pid)
  assert children.count(workers) == 0
  assert children.exited(workers, pid) == Error(Nil)
}

pub fn repeated_reset_keeps_one_admission_slot_until_worker_exit_test() -> Nil {
  let #(pid, commands, responsive) = start_reset_worker()
  let messages = process.new_subject()
  let workers = children.new() |> children.register(pid, 1)

  let stopping = children.reset(workers, pid, messages)

  assert children.reset(stopping, pid, messages) == stopping
  assert children.count(stopping) == 1

  process.send(commands, Nil)
  assert process.receive(responsive, 1000) == Ok(Nil)

  let monitor = process.monitor(pid)
  process.send(commands, Nil)
  assert worker_exit(monitor)
    == process.ProcessDown(monitor, pid, process.Normal)

  let assert Ok(#(workers, 1)) = children.exited(stopping, pid)
  assert children.count(workers) == 0
}

pub fn reset_timeout_only_kills_the_matching_stopping_worker_test() -> Nil {
  let #(pid, commands, responsive) = start_reset_worker()
  let monitor = process.monitor(pid)
  let workers = children.new() |> children.register(pid, 1)

  children.kill_if_stopping(workers, pid, 1)

  let stopping = children.reset(workers, pid, process.new_subject())
  children.kill_if_stopping(stopping, pid, 3)
  process.send(commands, Nil)
  assert process.receive(responsive, 1000) == Ok(Nil)

  children.kill_if_stopping(stopping, pid, 1)
  assert worker_exit(monitor)
    == process.ProcessDown(monitor, pid, process.Killed)

  let assert Ok(#(workers, 1)) = children.exited(stopping, pid)
  children.kill_if_stopping(workers, pid, 1)
}

fn start_reset_worker() -> #(
  process.Pid,
  process.Subject(Nil),
  process.Subject(Nil),
) {
  let ready = process.new_subject()
  let responsive = process.new_subject()

  let pid =
    process.spawn_unlinked(fn() {
      process.trap_exits(True)
      let commands = process.new_subject()
      process.send(ready, commands)

      let assert Ok(Nil) = process.receive(commands, 2000)
      process.send(responsive, Nil)
      let _finished = process.receive(commands, 2000)
    })

  let assert Ok(commands) = process.receive(ready, 1000)

  #(pid, commands, responsive)
}

fn worker_exit(monitor: process.Monitor) -> process.Down {
  let selector =
    process.new_selector()
    |> process.select_specific_monitor(monitor, function.identity)

  let assert Ok(down) = process.selector_receive(selector, 1000)

  down
}
