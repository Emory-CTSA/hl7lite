#!/usr/bin/env python3
"""Prints the FNV-1a 64-bit hash (16 hex digits) that hl7core_runner --digit-stats uses for MSH-3, MSH-4 and OBX.3 keys.

usage: tools/hash_code.py CODE   (CODE = the field text exactly as in the message, e.g. 'LAB^HOSP')
"""
import sys


def fnv1a64(data: bytes) -> str:
    h = 0xCBF29CE484222325
    for b in data:
        h = ((h ^ b) * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return f"{h:016x}"


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    print(fnv1a64(sys.argv[1].encode()))
