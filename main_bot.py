"""
델타 뉴트럴 봇 메인 실행 파일
Lighter x NADO — WebSocket 실시간 호가 기반
"""

import logging
import os
import time
import signal
import sys
from colorama import init, Fore, Style

from runtime_boundary_guard import assert_nado_boundary

assert_nado_boundary()

from config import load_config, validate_config
from strategy_base import DeltaNeutralStrategy, BotState, MIN_ENTRY_SPREAD

init(autoreset=True)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(os.getenv("BOT_LOG_PATH", "bot.log")),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# 메인 루프 폴링 간격 (초) — WebSocket이 실시간 갱신하므로 짧게 유지 (1-2초 에피소드 캐치용 50ms)
LOOP_INTERVAL = 0.05

# 상태 출력 간격 (초)
STATUS_INTERVAL = 30


class DeltaNeutralBot:
    """델타 뉴트럴 봇 메인 컨트롤러"""

    def __init__(self):
        self.running  = False
        self.strategy: DeltaNeutralStrategy = None
        signal.signal(signal.SIGINT,  self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

    def _signal_handler(self, sig, frame):
        print(f"\n{Fore.YELLOW}⚠️  종료 신호 감지 — 안전하게 종료 중...{Style.RESET_ALL}")
        self.stop()

    # ──────────────────────────────────────────────
    # 시작
    # ──────────────────────────────────────────────

    def start(self):
        print(f"{Fore.CYAN}{'='*65}")
        print(f"{Fore.CYAN}🚀 델타 뉴트럴 봇")
        print(f"{Fore.CYAN}{'='*65}{Style.RESET_ALL}\n")

        # 설정 로드
        config = load_config()
        validate_config(config)

        print(f"{Fore.GREEN}✅ 설정 로드 완료{Style.RESET_ALL}")
        print(f"   거래 페어  : {config.bot.trading_pair}")
        print(f"   자본금     : ${config.bot.capital_usdc:,.2f}")
        print(f"   레버리지   : {config.bot.leverage}x")

        from strategy_base import TRADEABLE_COINS, TRADEABLE_PAIRS
        print(f"   매매 코인  : {TRADEABLE_COINS}")
        print(f"   매매 페어  : {[f'{ea.upper()} ↔ {eb.upper()}' for (ea, eb) in TRADEABLE_PAIRS]}")
        threshold_text = ", ".join(
            f"{ea.upper()} ↔ {eb.upper()} {MIN_ENTRY_SPREAD.get((ea, eb), 0.0):.4%}"
            for (ea, eb) in TRADEABLE_PAIRS
        )
        print(f"   진입 임계값: {threshold_text}\n")

        # 전략 엔진 초기화
        print(f"{Fore.YELLOW}⚙️  전략 엔진 초기화 중...{Style.RESET_ALL}")
        self.strategy = DeltaNeutralStrategy(config)
        print(f"{Fore.GREEN}✅ 전략 엔진 초기화 완료{Style.RESET_ALL}\n")

        # WebSocket 구독 시작
        print(f"{Fore.YELLOW}📡 WebSocket 구독 시작...{Style.RESET_ALL}")
        self.strategy.start_websockets()
        print(f"{Fore.GREEN}✅ WebSocket 연결 완료{Style.RESET_ALL}\n")

        # 재시작 복구 로직: DB 미청산 사이클 / 거래소 포지션 교차 검증
        print(f"{Fore.YELLOW}🔍 재시작 복구 상태 확인 중...{Style.RESET_ALL}")
        import asyncio as _asyncio
        _asyncio.run(self.strategy._recover_state_on_startup())
        if self.strategy.state.name == "HOLDING":
            print(f"{Fore.CYAN}♻️  이전 포지션 복원 완료 — HOLDING 상태로 청산 감시 재개{Style.RESET_ALL}\n")
        else:
            print(f"{Fore.GREEN}✅ 복구 검사 완료 — IDLE 상태로 정상 기동{Style.RESET_ALL}\n")

        # 현재 상태 출력
        self.strategy.print_status()

        # 사용자 확인
        print(f"{Fore.YELLOW}봇을 시작하시겠습니까?{Style.RESET_ALL}")
        print("  1. 스프레드 감지 시 자동 진입/청산 시작")
        print("  2. 상태 확인만 하고 종료")
        print("  3. 취소")

        choice = input("\n선택 (1-3): ").strip()

        if choice == '1':
            print(f"\n{Fore.GREEN}🤖 봇 실행 시작...{Style.RESET_ALL}\n")
            self.running = True
            self._run_loop()


        elif choice == '2':
            self.strategy.print_status()

        else:
            print(f"\n{Fore.YELLOW}취소됨{Style.RESET_ALL}")

    # ──────────────────────────────────────────────
    # 메인 루프
    # ──────────────────────────────────────────────

    def _run_loop(self):
        """
        WebSocket 호가 기반 메인 루프

        - LOOP_INTERVAL 마다 run_one_cycle() 호출
        - STATUS_INTERVAL 마다 상태 출력
        - 손절 조건 체크
        """
        last_status_ts = 0.0

        print(f"{Fore.GREEN}{'='*65}")
        print(f"{Fore.GREEN}🤖 실행 중...  (Ctrl+C 로 안전 종료)")
        print(f"{Fore.GREEN}{'='*65}{Style.RESET_ALL}\n")

        while self.running:
            try:
                now = time.time()

                # ── 1사이클 실행 ──
                self.strategy.run_one_cycle()

                # ── 비상 정지 감지 ──
                if self.strategy.state == BotState.EMERGENCY:
                    print(f"\n{Fore.RED}🚨 비상 정지 상태 — 봇 종료{Style.RESET_ALL}")
                    self.stop()
                    break

                # ── 손절 확인 (HOLDING 상태일 때만) ──
                if self.strategy.state == BotState.HOLDING:
                    self._check_stop_loss(self.strategy.config.bot.stop_loss_percent)

                # ── 주기적 상태 출력 ──
                if now - last_status_ts >= STATUS_INTERVAL:
                    self.strategy.print_status()
                    last_status_ts = now

                time.sleep(LOOP_INTERVAL)

            except Exception as e:
                logger.error(f"루프 오류: {e}", exc_info=True)
                time.sleep(5)

    def _check_stop_loss(self, stop_loss_pct: float):
        """
        미실현 손익 기반 손절 확인

        Args:
            stop_loss_pct: 손절 퍼센트 (예: 5 → -5% 이하면 청산)
        """
        try:
            total_pnl = 0.0
            coin = getattr(self.strategy, "_active_coin", None) or getattr(self.strategy, "_coin", "")
            active_sides = getattr(self.strategy, "active_sides", {})

            if "grvt" in active_sides:
                grvt_pos = self.strategy.grvt.get_position(f"{coin}_USDT_Perp")
                if grvt_pos:
                    total_pnl += grvt_pos.get('unrealized_pnl', 0)

            if "pac" in active_sides:
                pac_pos = self.strategy.pacifica.get_position(coin)
                if pac_pos:
                    total_pnl += pac_pos.get('unrealized_pnl', 0)

            if "nado" in active_sides and getattr(self.strategy, "nado", None):
                for pos in self.strategy.nado.get_positions_sync():
                    sym = (pos.get("symbol") or pos.get("coin") or "").upper()
                    if coin.upper() in sym:
                        total_pnl += pos.get("unrealized_pnl", pos.get("pnl", 0))

            if "lighter" in active_sides and getattr(self.strategy, "lighter", None):
                import asyncio
                for pos in asyncio.run(self.strategy.lighter.get_positions()):
                    sym = (pos.get("symbol") or pos.get("coin") or "").upper()
                    if coin.upper() in sym:
                        total_pnl += pos.get("pnl", pos.get("unrealized_pnl", 0))

            capital = self.strategy.config.bot.capital_usdc
            pnl_pct = (total_pnl / capital * 100) if capital > 0 else 0

            if pnl_pct < -stop_loss_pct:
                print(f"\n{Fore.RED}🛑 손절 발동! PnL: {pnl_pct:+.2f}% — 포지션 청산{Style.RESET_ALL}")
                self.strategy.notifier.notify_stop_loss(
                    coin=coin,
                    pnl_pct=pnl_pct,
                    pnl_usd=total_pnl
                )
                self.strategy.do_exit("stop_loss")

        except Exception as e:
            logger.error(f"손절 확인 오류: {e}")

    # ──────────────────────────────────────────────
    # 종료
    # ──────────────────────────────────────────────

    def stop(self):
        if not self.running and self.strategy is None:
            return

        self.running = False

        print(f"\n{Fore.YELLOW}{'='*65}")
        print(f"{Fore.YELLOW}🛑 봇 종료 중...")
        print(f"{Fore.YELLOW}{'='*65}{Style.RESET_ALL}\n")

        if self.strategy:
            # WebSocket 중단 + 중지 알림
            self.strategy.stop_websockets(reason="manual_stop")

            # 최종 상태
            self.strategy.print_status()

            # 포지션이 열려있으면 청산 여부 묻기
            if self.strategy.state == BotState.HOLDING:
                print(f"\n{Fore.RED}⚠️  포지션이 열려있습니다!{Style.RESET_ALL}")
                print(f"{Fore.YELLOW}청산하시겠습니까? (y/n): {Style.RESET_ALL}", end='')
                try:
                    choice = input().strip().lower()
                    if choice == 'y':
                        self.strategy.do_exit("manual_stop")
                        print(f"{Fore.GREEN}✅ 포지션 청산 완료{Style.RESET_ALL}")
                    else:
                        print(f"{Fore.CYAN}포지션 유지 — 수동 관리 필요{Style.RESET_ALL}")
                except Exception:
                    print(f"\n{Fore.RED}포지션 강제 청산{Style.RESET_ALL}")
                    self.strategy.do_exit("force_stop")

        print(f"\n{Fore.GREEN}{'='*65}")
        print(f"{Fore.GREEN}✅ 봇 종료 완료")
        print(f"{Fore.GREEN}{'='*65}{Style.RESET_ALL}\n")
        sys.exit(0)


def main():
    bot = DeltaNeutralBot()
    bot.start()


if __name__ == "__main__":
    main()
