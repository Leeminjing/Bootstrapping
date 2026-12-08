"""Payload limits shared with the Runner gRPC broker."""

MAX_MESSAGE = 32 * 1024 * 1024
MAX_PAYLOAD = MAX_MESSAGE - (64 * 1024)
