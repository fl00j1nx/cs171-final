.PHONY: start add delete pause resume killall clean

NODE ?=
SONG ?=

start: killall
	python3 main.py

add:
	@test -n "$(NODE)" -a -n "$(SONG)" || (echo "usage: make add NODE=k SONG=song"; exit 1)
	python3 main.py add $(NODE) "$(SONG)"

delete:
	@test -n "$(NODE)" -a -n "$(SONG)" || (echo "usage: make delete NODE=k SONG=song"; exit 1)
	python3 main.py delete $(NODE) "$(SONG)"

pause:
	@test -n "$(NODE)" || (echo "usage: make pause NODE=k"; exit 1)
	python3 main.py pause $(NODE)

resume:
	@test -n "$(NODE)" || (echo "usage: make resume NODE=k"; exit 1)
	python3 main.py resume $(NODE)

killall:
	python3 main.py killall

clean:
	rm -f student_*.pid *.log *.txt