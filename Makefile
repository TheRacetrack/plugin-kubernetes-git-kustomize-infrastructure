bundle:
	cd src &&\
	curl -L https://github.com/getsops/sops/releases/download/v3.12.1/sops-v3.12.1.linux.amd64 -o sops &&\
	racetrack plugin bundle --out=.. &&\
	racetrack plugin bundle --out=.. --out-filename=latest.zip

install:
	racetrack plugin install --replace latest.zip
