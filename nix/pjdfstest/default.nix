# pjdfstest, the POSIX conformance suite for filesystems (issue #75).
# Not in nixpkgs. Upstream has no recent release tags, so this pins a
# master commit.
#
# Laid out the way tests/misc.sh expects: it walks up from each .t
# file until it finds an executable `pjdfstest` and sources
# tests/conf, so the binary sits beside tests/ under share/pjdfstest.
# The suite must run as root, from a directory on the filesystem under
# test:
#
#   cd /mnt/under-test && pjdfstest-prove -rv \
#     $out/share/pjdfstest/tests/rename
#
# pjdfstest-prove is perl's prove with the tools the .t scripts shell
# out to (uname, df, awk, grep, id, openssl, ...) on PATH, so a run does not
# depend on what the host happens to have installed.
{
  lib,
  stdenv,
  fetchFromGitHub,
  autoreconfHook,
  makeWrapper,
  perl,
  coreutils,
  gawk,
  gnugrep,
  gnused,
  openssl,
}:
stdenv.mkDerivation {
  pname = "pjdfstest";
  version = "0.1-unstable-2026-08-07";

  src = fetchFromGitHub {
    owner = "pjd";
    repo = "pjdfstest";
    rev = "85a8aea9e685999ef0540392fd80535f873d7ff7";
    hash = "sha256-tYF5D2JAvDn/a6y52EVHwzg8iRtZ72g84iDJgqK+xBw=";
  };

  nativeBuildInputs = [
    autoreconfHook
    makeWrapper
  ];

  # Only the pjdfstest binary is needed; upstream has no install rule
  # for the test tree.
  buildFlags = [ "pjdfstest" ];

  installPhase = ''
    runHook preInstall
    share=$out/share/pjdfstest
    mkdir -p $share $out/bin
    install -m755 pjdfstest $share/pjdfstest
    cp -r tests $share/tests
    patchShebangs $share/tests
    makeWrapper ${perl}/bin/prove $out/bin/pjdfstest-prove \
      --prefix PATH : ${
        lib.makeBinPath [
          coreutils
          gawk
          gnugrep
          gnused
          openssl # misc.sh's name generators hash /dev/urandom
        ]
      }
    runHook postInstall
  '';

  meta = {
    description = "POSIX filesystem conformance test suite";
    homepage = "https://github.com/pjd/pjdfstest";
    license = lib.licenses.bsd2;
    platforms = lib.platforms.linux;
  };
}
