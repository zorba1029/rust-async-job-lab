#!/usr/bin/env bash
# 12주차: 통합 시나리오 5개를 차례로 실행하고 결과를 한 표로 모은다.
# ⚠ db-outage는 mysql을, shutdown은 backend를 멈췄다 띄운다. 실행 이미지로 떠 있어야 한다 (shutdown 전제).
# 실행: 저장소 루트에서  backend/scripts/run-all.sh   (약 2분)

cd "$(dirname "$0")" || exit 1
results=()
for s in cancel saturation failure db-outage shutdown; do
    printf '\n\033[1m══════════ %s ══════════\033[0m\n' "$s"
    if ./scenario-$s.sh; then results+=("✔ $s"); else results+=("✘ $s"); fi
done
printf '\n\033[1m══════════ 요약 ══════════\033[0m\n'
printf '  %s\n' "${results[@]}"
! printf '%s\n' "${results[@]}" | grep -q '✘'
