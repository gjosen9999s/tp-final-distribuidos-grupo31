#!/usr/bin/env python3
"""
Chaos Monkey: mata contenedores al azar con `docker kill` para probar la tolerancia a fallas.
"""
import argparse
import collections
import fnmatch
import random
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime

DEFAULT_PROTECTED = ["*rabbitmq*", "article_handler", "client*", "log_controller", "tokenizer*"]

STOP = threading.Event()


def log(message):
    print(f"{datetime.now():%H:%M:%S} [CHAOS] {message}", flush=True)


def matches(name, patterns):
    return any(fnmatch.fnmatchcase(name, pattern) for pattern in patterns)


def docker_ps():
    try:
        result = subprocess.run(
            ["docker", "ps", "--format", "{{.Names}}"],
            capture_output=True, text=True, timeout=20,
        )
    except FileNotFoundError:
        raise RuntimeError("no se encontró el comando 'docker' en el PATH")
    except subprocess.TimeoutExpired:
        raise RuntimeError("'docker ps' tardó más de 20 s")
    if result.returncode != 0:
        raise RuntimeError(f"'docker ps' falló: {result.stderr.strip()}")
    return sorted(line.strip() for line in result.stdout.splitlines() if line.strip())


def docker_kill(name):
    try:
        result = subprocess.run(
            ["docker", "kill", name], capture_output=True, text=True, timeout=30
        )
    except subprocess.TimeoutExpired:
        return False, "timeout de 30 s"
    if result.returncode == 0:
        return True, "ok"
    return False, result.stderr.strip() or f"exit code {result.returncode}"


def pick_victim(running, protected, wd_prefix, wd_floor, rng):
    candidates = [name for name in running if not matches(name, protected)]
    watchdogs_alive = sum(1 for name in running if name.startswith(wd_prefix))
    floor_active = watchdogs_alive <= wd_floor
    pool = [n for n in candidates if not n.startswith(wd_prefix)] if floor_active else candidates
    victim = rng.choice(pool) if pool else None
    return victim, len(candidates), watchdogs_alive, floor_active and any(
        n.startswith(wd_prefix) for n in candidates
    )


def pause(seconds):
    return not STOP.wait(max(0.0, seconds))

class Stats:
    def __init__(self):
        self.rounds = 0
        self.counts = collections.Counter()
        self.per_target = collections.Counter()


def kill_one(args, protected, rng, stats, round_no, index):
    tag = f"ronda {round_no}, kill {index}/{args.kills_per_round}"
    try:
        running = docker_ps()
    except RuntimeError as exc:
        log(f"[WARN] ({tag}) no se pudo listar contenedores: {exc}")
        stats.counts["errores_docker"] += 1
        return

    victim, n_candidates, wd_alive, floor_hit = pick_victim(
        running, protected, args.watchdog_prefix, args.watchdog_floor, rng
    )
    if victim is None:
        log(f"[SKIP] ({tag}) no hay contenedores candidatos (corriendo: {len(running)}, "
            f"no protegidos: {n_candidates})")
        stats.counts["sin_candidatos"] += 1
        return

    note = f" [piso de watchdogs: quedan {wd_alive}, no se tocan]" if floor_hit else ""
    if args.dry_run:
        log(f"[DRY-RUN] ({tag}) mataría a '{victim}' "
            f"(candidatos {n_candidates}, watchdogs vivos {wd_alive}){note}")
        stats.counts["simulados"] += 1
        stats.per_target[victim] += 1
        return

    log(f"[KILL] ({tag}) docker kill {victim} "
        f"(candidatos {n_candidates}, watchdogs vivos {wd_alive}){note}")
    ok, detail = docker_kill(victim)
    if ok:
        log(f"       -> '{victim}' muerto")
        stats.counts["kills"] += 1
        stats.per_target[victim] += 1
    else:
        log(f"       -> FALLÓ: {detail}")
        stats.counts["fallidos"] += 1


def run(args):
    unprotected = [p for p in args.unprotect if p not in DEFAULT_PROTECTED]
    for unprotect in unprotected:
        print(f"Aviso: --unprotect '{unprotect}' no está en la lista por defecto {DEFAULT_PROTECTED}",
              file=sys.stderr)
    protected = [p for p in DEFAULT_PROTECTED if p not in args.unprotect] + args.protect

    try:
        running = docker_ps()
    except RuntimeError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2

    rng = random.Random()
    stats = Stats()
    t_start = time.monotonic()
    deadline = t_start + args.duration if args.duration > 0 else None

    log("Chaos Monkey iniciado")
    log(f"  protegidos       : {protected}")
    log(f"  espera inicial   : {args.initial_delay}s | intervalo: {args.interval}s "
        f"{'sin límite' if deadline is None else str(args.duration) + 's'}")
    log(f"  kills por ronda  : {args.kills_per_round} (separados {args.kill_spacing}s) | "
        f"piso de '{args.watchdog_prefix}*': {args.watchdog_floor}")
    log(f"  contenedores corriendo ahora: {len(running)}")
    if args.until_clients_done:
        log(f"  se detendrá cuando terminen los clientes ('{args.client_pattern}')")

    if args.initial_delay > 0:
        log(f"esperando {args.initial_delay}s antes de la primera ronda...")
        pause(args.initial_delay)

    seen_client = False
    while not STOP.is_set():
        if deadline is not None and time.monotonic() >= deadline:
            log("duración máxima alcanzada")
            break

        if args.until_clients_done:
            try:
                clients = [n for n in docker_ps() if fnmatch.fnmatchcase(n, args.client_pattern)]
            except RuntimeError as exc:
                log(f"[WARN] no se pudo consultar a los clientes: {exc}")
                clients = None
            if clients:
                seen_client = True
            elif clients is not None and seen_client:
                log("ya no quedan clientes corriendo: fin")
                break

        stats.rounds += 1
        log(f"--- ronda {stats.rounds} ---")
        for index in range(1, args.kills_per_round + 1):
            if STOP.is_set():
                break
            kill_one(args, protected, rng, stats, stats.rounds, index)
            if index < args.kills_per_round and not pause(args.kill_spacing):
                break
        if STOP.is_set():
            break

        wait = args.interval
        wait = max(0.0, wait)
        if deadline is not None:
            wait = min(wait, max(0.0, deadline - time.monotonic()))
        log(f"próxima ronda en {wait:.1f}s")
        pause(wait)

    print_summary(stats, time.monotonic() - t_start, args.dry_run)
    return 0


def print_summary(stats, elapsed, dry_run):
    log("=" * 50)
    log(f"RESUMEN: {elapsed:.1f}s | rondas: {stats.rounds}")
    keys = ("simulados",) if dry_run else ("kills", "fallidos")
    for key in keys + ("sin_candidatos", "errores_docker"):
        if stats.counts[key]:
            log(f"  {key}: {stats.counts[key]}")
    if stats.per_target:
        log("  por contenedor:")
        for name, count in sorted(stats.per_target.items(), key=lambda kv: (-kv[1], kv[0])):
            log(f"    {name}: {count}")


def _number(kind, minimum, strict):
    def parse(text):
        try:
            value = kind(text)
        except ValueError:
            raise argparse.ArgumentTypeError(f"'{text}' no es un número válido")
        if value < minimum or (strict and value == minimum):
            raise argparse.ArgumentTypeError(
                f"debe ser {'mayor que' if strict else 'mayor o igual a'} {minimum}"
            )
        return value
    return parse


def parse_args(argv=None):
    p = argparse.ArgumentParser(
        description="Chaos Monkey basado en `docker kill`.",
        epilog=__doc__.split("Ejemplos:")[1] if "Ejemplos:" in __doc__ else None,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    t = p.add_argument_group("tiempos (segundos)")
    t.add_argument("--interval", type=_number(float, 0, True), default=30.0,
                   help="tiempo entre rondas de kills (default: 30)")
    t.add_argument("--initial-delay", type=_number(float, 0, False), default=0.0,
                   help="espera antes de la primera ronda (default: 0)")
    t.add_argument("--kill-spacing", type=_number(float, 0, False), default=0.0,
                   help="pausa entre kills dentro de una misma ronda (default: 0)")
    t.add_argument("--duration", type=_number(float, 0, False), default=0.0,
                   help="duración total máxima; 0 = sin límite (default: 0)")

    k = p.add_argument_group("qué se mata")
    k.add_argument("--kills-per-round", type=_number(int, 1, False), default=1,
                   help="cantidad de contenedores a matar por ronda (default: 1)")
    k.add_argument("--protect", action="append", default=[], metavar="PATRÓN",
                   help="patrón glob a proteger además de los de por defecto (repetible)")
    k.add_argument("--unprotect", action="append", default=[], metavar="PATRÓN",
                   help=f"quita un patrón de la lista por defecto {DEFAULT_PROTECTED} (repetible)")
    k.add_argument("--watchdog-prefix", default="watchdog_",
                   help="prefijo de los watchdogs (default: watchdog_)")
    k.add_argument("--watchdog-floor", type=_number(int, 0, False), default=1,
                   help="cantidad mínima de watchdogs que deben quedar vivos (default: 1)")

    c = p.add_argument_group("cuándo terminar / modo de prueba")
    c.add_argument("--until-clients-done", action="store_true",
                   help="termina cuando ya no haya clientes corriendo (se evalúa al inicio de "
                        "cada ronda; espera a ver al menos un cliente antes de empezar a mirar)")
    c.add_argument("--client-pattern", default="client*",
                   help="patrón de los contenedores cliente para --until-clients-done (default: client*)")
    c.add_argument("--dry-run", action="store_true",
                   help="solo muestra a quién mataría, sin ejecutar docker kill")
    return p.parse_args(argv)


def main():
    args = parse_args()

    def on_signal(signum, frame):
        if not STOP.is_set():
            log("interrupción recibida: terminando...")
        STOP.set()

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)
    sys.exit(run(args))


if __name__ == "__main__":
    main()