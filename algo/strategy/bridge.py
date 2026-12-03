"""The strategy's command sequences, sent through the shared NATS service (algo.comms.nats_service.NatsService).

`Bridge` holds no connection of its own. It knows the portfolio book and the order of commands for a swap, a retire, an
exit; the service does the sending, keeps the commands of one portfolio in order and lets different portfolios overlap.
Each bridge is one named client of the service and has its own sending switch (`send_on()` / `send_off()`, starting OFF), so
one algo stopping never stops another. A command goes out only while the service's master switch AND this bridge's own switch
are on; with either off, signals are still computed but no command is sent.
"""
from __future__ import annotations

import asyncio
import time
from concurrent.futures import Future
from typing import Awaitable, Callable

from algo.comms.nats_service import NO_SERVICE, Call, NatsService, Reply
from algo.core.pfstate import PfState
from algo.core.plugin import Plugin
from algo.strategy.book import Portfolios
from algo.strategy.config import BridgeConfig


def _need(reply: Reply, what: str) -> Reply:
    if not reply.ok:
        raise RuntimeError(f"{what}: {reply.status} {reply.data or ''}".rstrip())
    return reply


async def _step(call: Call, cmd: str, payload: dict | None, what: str) -> Reply:
    return _need(await call(cmd, payload), what)


class Bridge(Plugin):
    name = "bridge"

    def __init__(self, cfg: BridgeConfig = BridgeConfig(), name: str = "bridge", book: str = "book", nats: str = "nats",
                 client: str | None = None):
        super().__init__(name)
        self.client = client or name                      # the name of this sender in the NATS service: its own sending switch
        self.requires = (book,)                           # the NATS service may start later, or be restarted
        self.book_name, self.nats_name = book, nats
        self.cfg = cfg
        self.book: Portfolios | None = None
        self._nats: NatsService | None = None
        self._enable_cbs: list[Callable[[], None]] = []
        self._halt_cbs: list[Callable[[], None]] = []
        self._close_cbs: list[Callable[[], None]] = []    # a strategy that closes its OWN positions (the US scripts: a limit order, never a squareup)
        self._hub = None                                  # the shared portfolio states this bridge listens to
        self._unhook: Callable[[], None] | None = None

    # ---- lifecycle ---------------------------------------------------------------------------
    def start(self) -> None:
        self.bind(None, self.app[self.book_name].state)
        self.nats.off(client=self.client)                    # (this also hooks the shared portfolio states, see `nats`)                    # every start begins OFF, even a re-paste of an algo that was sending
        self.log.info("sending through %s: %s", self.nats_name, self.nats.describe())
        book_user = getattr(self.book, "user", None)
        if self.cfg.user is not None and book_user is not None and self.cfg.user != book_user:
            self.log.warning("this bridge sends as user %s but its book belongs to user %s", self.cfg.user, book_user)
        users = self.nats.cfg.users if self.nats is not NO_SERVICE else ()
        if self.user is None and len(users) > 1:
            self.log.warning("the NATS service has users %s and this bridge names none: every command will be refused (no_user). "
                             "Use BridgeConfig(user=...)", list(users))
        elif self.user is not None and users and self.user not in users:
            self.log.warning("user %s is not one of the NATS service's users %s: commands will be refused", self.user, list(users))

    def bind(self, nats: "NatsService | None", book: Portfolios) -> None:
        """`nats` is for tests; a running bridge finds the service in the app by name each time it needs it."""
        self._nats, self.book = nats, book

    @property
    def nats(self):
        """The running NATS service, looked up every time so a stopped and restarted service is picked up. While there is
        none, a stand-in that answers "service_down" to everything and raises nothing."""
        svc = self._app.get(self.nats_name) if self._app is not None else self._nats
        svc = svc if svc is not None else NO_SERVICE
        if svc.states is not self._hub and self.book is not None:
            self._listen(svc.states)
        return svc

    # ---- what the console (or another algo) did to one of our portfolios -----------------------
    def _listen(self, hub) -> None:
        """Listen to the shared portfolio states, and tell them about the portfolios the book already had subscribed."""
        if self._unhook is not None:
            self._unhook()
        self._hub, self._unhook = hub, hub.on_change(self._on_pf)
        user = self.user
        if user is None:
            users = self.nats.cfg.users if self.nats is not NO_SERVICE else ()
            user = users[0] if len(users) == 1 else None
        if user is not None:
            for pf, option in list(self.book.subscribed.items()):
                hub.adopt(user, pf, option, paused=pf in self.book.paused)

    def _on_pf(self, user: int, pf: int, st: PfState) -> None:
        """A confirmed command on some portfolio. If it is ours, bring the book in line, so this algo knows what the console did:
        a pause or resume, a square up (the slot may start again on the next signal), or a tick / untick of the checkbox, which
        allows / blocks the slot (an unticked slot gets no new portfolio and no order until it is ticked again).
        A confirmed subscribe of one of our portfolios is also written into the book (`subscribed`), whoever sent it. The entry stays after an unsubscribe: a retired portfolio keeps its option."""
        book = self.book
        if book is None or (self.user is not None and user != self.user):
            return
        key = book.token_of_pf(pf)
        if key is None and pf not in book.subscribed:
            return                                        # not one of ours
        try:
            if st.cmd == "subscribe" and st.subscribed and st.option is not None and book.subscribed.get(pf) != int(st.option):
                book.subscribe(pf, int(st.option))        # whoever sent it (a script that subscribes by itself, the console, a typed command): the book records it, and Postgres
                                                          # (algo_pf_sub) keeps it, so algo_stop and an M2M breach can unsubscribe the portfolio, even after a restart
            if st.cmd == "pause_unpause":
                book.set_paused(pf, st.paused)
            elif st.cmd == "squareup" and key is not None:
                book.set_live(key, None)
            elif st.cmd in ("subscribe", "unsubscribe") and st.by != self.client and key is not None:
                book.set_allow(key, st.subscribed)
                self.log.info("PF %s %s from %s: slot %s", pf, "ticked" if st.subscribed else "UNTICKED", st.by,
                              "allowed" if st.subscribed else "blocked, no new orders until it is ticked again")
        except Exception:
            self.log.exception("portfolio state not applied")

    def on_stop(self) -> None:
        if self._unhook is not None:
            self._unhook()
        self._hub = self._unhook = None
        try:
            self.nats.off(client=self.client)                # a stopped strategy is OFF: its console button must not keep showing ON
        except Exception:
            self.log.exception("sending switch not turned off")

    @property
    def user(self) -> "int | None":
        """The user this strategy sends as: BridgeConfig(user=...), else the user of its book."""
        return self.cfg.user if self.cfg.user is not None else getattr(self.book, "user", None)

    @property
    def state(self) -> str:
        """For a UI: service_down, disconnected, dry, off or on (off also when this bridge has not switched sending on)."""
        base = self.nats.state
        return "off" if base == "on" and not self.nats.is_on(client=self.client) else base

    async def _pause(self, call: Call, pf: int, action: str) -> Reply:
        """Pause or unpause; the book is told only after the bridge has answered ok."""
        reply = await call("pause_unpause", {"Action": action})
        if reply.status == "ok":
            self.book.set_paused(pf, action == "Pause")
        return reply

    def _after_pause(self, fut: Future, pf: int, paused: bool) -> Future:
        """For a pause sent on its own: update the book when the answer arrives (and only if it was ok)."""
        def done(f):
            if not f.cancelled() and f.exception() is None and f.result().status == "ok":
                self.book.set_paused(pf, paused)
        fut.add_done_callback(done)
        return fut

    def describe(self) -> str:
        return f"via {self.nats_name}: {self.nats.describe()}"

    @property
    def sending(self) -> bool:
        """May this bridge send right now? The service's master switch and this bridge's own switch are both on."""
        return self.nats.allowed(self.client)

    @property
    def dry_run(self) -> bool:
        return self.nats.cfg.dry_run

    # ---- the send switch -----------------------------------------------------------------------
    def on_enable(self, callback: Callable[[], None]) -> Callable[[], None]:
        """Called after send_on(): strategies re-check tokens already sitting in a signal zone. Returns an unregister function."""
        self._enable_cbs.append(callback)
        return lambda: self._enable_cbs.remove(callback) if callback in self._enable_cbs else None

    def on_halt(self, callback: Callable[[], None]) -> Callable[[], None]:
        """Called by unsubscribe_all(): strategies stop producing signals. Returns an unregister function."""
        self._halt_cbs.append(callback)
        return lambda: self._halt_cbs.remove(callback) if callback in self._halt_cbs else None

    def on_close(self, callback: Callable[[], None]) -> Callable[[], None]:
        """This strategy closes its OWN positions, so "square up all" (the console / the UI button, exit_all) and algo_stop must NOT send the engine's squareup: they
        call this instead and wait for it. That is the US scripts' rule -- an exit is always a limit order on a new portfolio, whatever asked for it -- and without
        this hook an operator's square-up-all would bypass the spread gate, the chase and the exact-quantity logic that the rest of the script is built on.
        The callback closes everything and returns when it is done (or has given up); it must not raise. Returns an unregister function."""
        self._close_cbs.append(callback)
        return lambda: self._close_cbs.remove(callback) if callback in self._close_cbs else None

    @property
    def closes_itself(self) -> bool:
        """Has this strategy registered on_close()? The console asks before it decides what its square-up button
        even IS: a script that closes its own positions is told to do so, one that does not gets the engine's
        squareup, pause-first interlock and all, exactly as it always did."""
        return bool(self._close_cbs)

    def _closed_by_strategy(self, what: str) -> bool:
        """True when this strategy closes its own positions and has now been asked to: the callbacks are run HERE, in the caller's thread, so that whatever follows
        (an unsubscribe) only happens once they are done. False when no callback is registered and the caller should square up as before."""
        if not self._close_cbs:
            return False
        self.log.info("%s: this strategy closes its own positions (limit orders, no squareup) -- handing over to it", what)
        for cb in list(self._close_cbs):
            try:
                cb()
            except Exception:
                self.log.exception("%s: the strategy's own close failed; NOTHING was squared up, the positions may still be open", what)
        return True

    def send_off(self) -> None:
        """This algo keeps computing signals but sends nothing; other algos are not affected. A swap in flight finishes."""
        self.nats.off(client=self.client)
        self.book.changed()

    def send_on(self) -> bool:
        """This algo may send (it starts OFF). The service's master switch must be on too."""
        if not self.nats.on(client=self.client):
            return False
        self.book.changed()
        for cb in list(self._enable_cbs):
            cb()
        return True

    def submit(self, coro: Awaitable) -> bool:
        """Run a workflow (such as `swap`) without waiting. Returns False (and drops it) while sending is off."""
        return self.nats.go(coro, client=self.client) is not None

    # ---- command sequences ---------------------------------------------------------------------
    def _sub(self, option: int) -> dict:
        """The subscribe / unsubscribe payload: the service's defaults, then this automation's own fields (such as strategyname), then the option."""
        return {**self.nats.cfg.sub_payload, **self.cfg.subscribe, "T1": option}

    async def retire(self, old_pf: int) -> None:
        """The tracked token moves to another traded token: pause the old portfolio, optionally square it up and unsubscribe it.
        It keeps its number and traded token; a new portfolio takes over the tracked token."""
        cfg = self.cfg

        async def job(call: Call) -> None:
            _need(await self._pause(call, old_pf, "Pause"), f"pause of old PF {old_pf} not ok, new PF skipped")
            if cfg.squareup_on_repoint:
                await _step(call, "squareup", None, f"squareup of old PF {old_pf} not ok, new PF skipped")
            if cfg.unsubscribe_on_retire:
                reply = await call("unsubscribe", self._sub(self.book.subscribed.get(old_pf, 0)))
                if not reply.ok:                           # already paused and squared up: do not block the new PF
                    self.log.warning("unsubscribe of old PF %s not ok (left paused): %s", old_pf, reply.status)

        await self.nats.lane(old_pf, job, user=self.user, client=self.client)

    async def swap(self, pf: int, token: int, option: int, params: dict, prev_leg, prev_option,
                   old_pf: int | None = None) -> None:
        """[retire old PF] -> [subscribe the option] -> pause -> apply (maxqty = cap + add_qty) -> unpause.
        Stops, leaves the portfolio paused, and rolls the bookkeeping back on any failure."""
        book, cfg = self.book, self.cfg

        async def job(call: Call) -> None:
            seen = self.nats.pf_state(pf, self.user)
            held = bool(seen and seen.paused and seen.by != self.client)  # paused by the console (or another algo): their pause stands
            if book.subscribed.get(pf) is None:                           # new PF: subscribe it to the option
                await _step(call, "subscribe", self._sub(option), "subscribe not ok, apply skipped")
                book.subscribe(pf, option)
            _need(await self._pause(call, pf, "Pause"), "pause not ok, apply skipped")
            cap = book.caps.get(pf, 0) + cfg.add_qty
            await _step(call, "apply", {**params, "maxqty": cap}, "apply not ok, left paused")
            book.caps[pf] = cap
            if held:
                self.log.info("PF %s was paused by %s: applied, and left paused", pf, seen.by)
                return
            _need(await self._pause(call, pf, "UnPause"), "unpause not ok, may still be paused")

        try:
            if old_pf is not None:
                await self.retire(old_pf)
            await self.nats.lane(pf, job, user=self.user, client=self.client)
        except Exception as e:
            if old_pf is not None and book.subscribed.get(pf) is None:   # the new PF never reached the bridge
                book.revert(token, old_pf, pf)
            book.set_live(token, prev_leg, prev_option)                 # allow a retry on a later update
            book.last_fail[token] = time.time()
            self.log.error("PF %s swap FAILED: %r", pf, e)
            self.nats.note(pf, "swap", "failed", str(e), self.user or 0)

    def _exit_job(self, pf: int, pause: bool = True):
        async def job(call: Call) -> None:
            if pause:
                await self._pause(call, pf, "Pause")
            await call("squareup", None)
        return job

    def subscribed_option(self, pf: int) -> "int | None":
        """The contract this portfolio is subscribed to. First the book (a portfolio started through pf_activate); if the book has nothing, the NATS service's own record of the
        confirmed subscribe, which covers a script that sent its own subscribe (CrossOrder scripts such as 08 and 10). None when neither knows of a subscription."""
        opt = self.book.subscribed.get(pf)
        if opt is not None:
            return opt
        st = self.nats.pf_state(pf, self.user)
        return int(st.option) if st is not None and st.subscribed and st.option is not None else None

    def _unsubscribe_job(self, pf: int, pause: bool = True, squareup: bool = True):
        async def job(call: Call) -> None:
            opt = self.subscribed_option(pf)
            if opt is None:
                return
            steps = ((("pause_unpause", lambda: self._pause(call, pf, "Pause")),) if pause else ()) + (
                     (("squareup", lambda: call("squareup", None)),) if squareup else ()) + (
                     ("unsubscribe", lambda: call("unsubscribe", self._sub(opt))),)
            for cmd, step in steps:
                reply = await step()
                if not reply.ok:
                    self.log.warning("PF %s %s not ok, stopped for this PF: %s", pf, cmd, reply.status)
                    return
                if cmd == "squareup" and self.cfg.squareup_settle_s > 0:
                    await asyncio.sleep(self.cfg.squareup_settle_s)        # let the strategy send and fill its closing order before the unsubscribe destroys it
        return job

    # ---- operator actions (used by the console and by hand) ------------------------------------
    def _guard(self, what: str) -> bool:
        if not self.sending:
            if self.nats is NO_SERVICE:
                self.log.warning("%s NOT sent: the NATS service is not running (nats_start())", what)
            elif not self.nats.sending:
                self.log.info("[OFF] %s NOT sent: sending is off for everyone (nats_send(True))", what)
            else:
                self.log.info("[OFF] %s NOT sent: %s has not switched sending on (send_on())", what, self.client)
            return False
        return True

    def _dry(self, what: str) -> bool:
        if self.dry_run:
            self.log.info("[DRY] %s", what)
            return True
        return False

    def pause_pf(self, pf: int) -> "Future | None":
        """Returns the Future of the command (its Reply says how it went), or None when nothing was sent."""
        if not self._guard(f"pause PF {pf}"):
            return None
        if self._dry(f"pause {pf}"):
            self.book.set_paused(pf, True)
        else:
            return self._after_pause(self.nats.pause(pf, user=self.user, client=self.client), pf, True)

    def unpause_pf(self, pf: int) -> "Future | None":
        if not self._guard(f"unpause PF {pf}"):
            return None
        if self._dry(f"unpause {pf}"):
            self.book.set_paused(pf, False)
        else:
            return self._after_pause(self.nats.unpause(pf, user=self.user, client=self.client), pf, False)

    def squareup_pf(self, pf: int) -> "Future | None":
        """The console only allows this while the PF is paused."""
        if not self._guard(f"squareup PF {pf}"):
            return None
        fut = None if self._dry(f"squareup {pf}") else self.nats.squareup(pf, user=self.user, client=self.client)
        t = self.book.token_of_pf(pf)
        if t is not None:
            self.book.set_live(t, None)                    # a later signal may start this portfolio again
        return fut

    def pause_all(self) -> None:
        if not self._guard("pause_all"):
            return
        for pf in self.book.all_pfs():
            if not self._dry(f"pause {pf}"):
                self._after_pause(self.nats.pause(pf, user=self.user, client=self.client), pf, True)

    def unpause_all(self) -> None:
        """Current portfolios only: a retired one stays paused."""
        if not self._guard("unpause_all"):
            return
        for pf in self.book.current_pfs():
            if not self._dry(f"unpause {pf}"):
                self._after_pause(self.nats.unpause(pf, user=self.user, client=self.client), pf, False)

    def exit_all(self, pause: bool = True) -> None:
        """Square up every portfolio. `pause` (default True, the old behaviour): pause it first; False sends the squareup alone, with no pause step.
        A strategy that registered on_close() closes its own positions instead (a limit order, never a squareup) and nothing is sent from here."""
        if not self._guard("exit_all"):
            return
        if self._closed_by_strategy("exit_all"):
            for t in list(self.book.tracked):
                self.book.set_live(t, None)
            return
        for pf in self.book.all_pfs():
            if not self._dry(f"{'pause + ' if pause else ''}squareup {pf}"):
                self.nats.submit(pf, self._exit_job(pf, pause), user=self.user, client=self.client, label="exit")
        for t in list(self.book.tracked):
            self.book.set_live(t, None)

    def unsubscribe_all(self, pause: bool = True) -> "list | None":
        """Stop signals, then square up + unsubscribe every current portfolio. `pause` (default True, the old behaviour): pause it first; False skips that step.
        Returns the futures of the jobs (so a caller can wait for them to finish), or None when nothing was sent because the service is down, sending is OFF or this is a dry run."""
        if self.dry_run or not self.sending:
            self.log.warning("the NATS service is not running (nats_start())" if self.nats is NO_SERVICE
                             else "sending is OFF or dry run: call send_on() first (dry_run must be False)")
            return None
        for cb in list(self._halt_cbs):
            cb()
        closed = self._closed_by_strategy("unsubscribe_all")       # it closed its own positions with limit orders: the portfolios are then unsubscribed, not squared up
        pfs = self.book.current_pfs()
        futures = [self.nats.submit(pf, self._unsubscribe_job(pf, pause and not closed, squareup=not closed),
                                    user=self.user, client=self.client, label="unsubscribe") for pf in pfs]
        for t in list(self.book.tracked):
            self.book.set_live(t, None)
        self.log.info("unsubscribing %d portfolio(s), watch the log", len(pfs))
        return [f for f in futures if f is not None]
