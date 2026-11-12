FROM alpine:3.23.4@sha256:5b10f432ef3da1b8d4c7eb6c487f2f5a8f096bc91145e68878dd4a5019afde11
RUN apk add --no-cache busybox-extras git git-daemon \
    && mkdir -p /srv/git /srv/http/cgi-bin \
    && ln -s "$(git --exec-path)/git-http-backend" /srv/http/cgi-bin/git \
    && chown 65532:65532 /srv/git
ENV GIT_PROJECT_ROOT=/srv/git GIT_HTTP_EXPORT_ALL=1
USER 65532:65532
ENTRYPOINT ["busybox-extras", "httpd", "-f", "-p", "8080", "-h", "/srv/http"]
