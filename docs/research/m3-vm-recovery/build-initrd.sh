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
(cd guest && find . -print0 | cpio --null -o -H newc --owner=0:0 --quiet | gzip -1) > guest.cpio.gz.tmp
mv guest.cpio.gz.tmp guest.cpio.gz
sha256sum kernel busybox probe guest.cpio.gz > guest-assets.sha256
