set -e
B=/workspace/linkedin/bench-2026-12-03
for v in 18.7 19.0; do
  mkdir -p /tmp/b1203 && cd /tmp/b1203 && tar xjf $B/src/postgresql-$v.tar.bz2 && cd postgresql-$v
  ./configure --prefix=$B/pg-$v --without-icu --with-readline -q CFLAGS="-O2" 
  make -s -j8 && make -s install
  (cd contrib/pg_stat_statements && make -s -j8 install)
done
echo BUILD_DONE
