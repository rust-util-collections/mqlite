#!/bin/sh
set -eu
test -f kernel && test -f busybox && test -f probe
mkdir -p guest/bin guest/dev guest/proc guest/sys guest/mnt guest/tmp guest/lib64
cp busybox guest/bin/busybox
ln -sf busybox guest/bin/sh
cp init guest/init
chmod 755 guest/init
cp probe guest/probe
cp lib64/* guest/lib64/
trap 'rm -f guest.list.tmp guest.cpio.tmp guest.cpio.gz.tmp guest-assets.sha256.tmp' EXIT
(
    cd guest
    find . -print0 > ../guest.list.tmp
    cpio --null -o -H newc --owner=0:0 --quiet < ../guest.list.tmp > ../guest.cpio.tmp
)
gzip -1 -c guest.cpio.tmp > guest.cpio.gz.tmp
rm -f guest.list.tmp guest.cpio.tmp
mv guest.cpio.gz.tmp guest.cpio.gz
sha256sum kernel busybox probe guest.cpio.gz > guest-assets.sha256.tmp
mv guest-assets.sha256.tmp guest-assets.sha256
