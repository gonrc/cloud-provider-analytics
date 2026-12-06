#!/usr/bin/env bash
# Deja el final de cada log del CI como anotación de la corrida: aviso si el paso
# terminó bien, error si no. Las anotaciones se ven en la página de la corrida y por
# la API pública, sin permisos sobre los logs.
#   scripts/ci_anotar.sh logs/pipeline.log [más logs]
for f in "$@"; do
  [ -f "$f" ] || continue
  if grep -qE "Traceback|^FAILED|[0-9]+ failed|[0-9]+ errors?( |$)|controles fallidos: [^n]" "$f"; then
    nivel=error; lineas=60
  else
    nivel=notice; lineas=25
  fi
  # Las anotaciones no admiten saltos de línea literales: se codifican como %0A.
  texto=$(tail -n "$lineas" "$f" | cut -c1-300 | sed -e 's/%/%25/g' -e 's/\r//g' | awk 'BEGIN{ORS="%0A"} {print}')
  echo "::${nivel} title=$(basename "$f")::${texto}"
done
exit 0
