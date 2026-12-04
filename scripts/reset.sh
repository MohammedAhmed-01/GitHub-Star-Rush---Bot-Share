#!/bin/sh
# reset.sh - wipes EVERYTHING (containers, volumes, checkpoints) for a clean start.
docker compose down -v
docker run --rm -v "$(pwd)/checkpoints:/c" -v "$(pwd)/data/output:/o" alpine \
  sh -c "rm -rf /c/* /o/*"
echo "Clean. Start again with:  docker compose up -d --build"
