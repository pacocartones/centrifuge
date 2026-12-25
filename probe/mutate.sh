set -e
f=internal/memstream/stream.go
case "$1" in
  m-never) sed -i 's/if version > 0 {/if false {/' $f ;;
  m-first-only) sed -i 's/if version > 0 {/if version > 0 \&\& s.version.Version == 0 {/' $f ;;
  m-above-two) sed -i 's/if version > 0 {/if version > 2 {/' $f ;;
  m-epoch-lost) sed -i '0,/^\treturn s.top, nil$/s//\ts.version.Epoch = versionEpoch\n\treturn s.top, nil/' $f ;;
  *) exit 0 ;;
esac
git diff
! git diff --quiet
