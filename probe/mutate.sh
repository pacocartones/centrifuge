set -e
sub() { python3 - "$@" <<'P'
import sys
f,a,b=sys.argv[1:]; s=open(f).read(); assert s.count(a)==1,(f,a,s.count(a)); open(f,'w').write(s.replace(a,b))
P
}
case $1 in
  IR1-m-always) sub broker_redis.go 'if _, err := resp.ToArray(); err == nil {' 'if _, err := resp.ToArray(); err == nil || resultExpire != "" {' ;;
  IR1-m-no-reason) sub broker_redis.go 'return PublishResult{Suppressed: true, SuppressReason: SuppressReasonIdempotency}, nil' 'return PublishResult{Suppressed: true}, nil' ;;
  IR1-m-inverted) sub broker_redis.go 'if _, err := resp.ToArray(); err == nil {' 'if _, err := resp.ToArray(); err != nil {' ;;
  RS1-m-two) python3 - <<'P'
s=open('map_broker_redis.go').read(); a='opts.Filter.Since.Offset <= 1 {'; assert s.count(a)==1; open('map_broker_redis.go','w').write(s.replace(a,'opts.Filter.Since.Offset <= 2 {'))
P
  ;;
  IR1-m-nil) sub broker_redis.go $'offset, err := replies[0].AsInt64()\n\tif err != nil && !rueidis.IsRedisNil(err) {' $'offset, err := replies[0].AsInt64()\n\tif err != nil {' ;;
  IR1-m-not-sharded) sub broker_redis.go $'\t\tif resultExpire != "" {\n\t\t\t// Only' $'\t\tif resultExpire != "" && !useShardedPublish {\n\t\t\t// Only' ;;
  RS1-m-only-one) sub map_broker_redis.go 'opts.Filter.Since.Offset <= 1 {' 'opts.Filter.Since.Offset == 1 {' ;;
esac
git diff --stat
