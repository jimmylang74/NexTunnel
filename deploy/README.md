# NexTunnel Deployment

This directory is for deployment files. Actual configs and binaries should NOT be committed.

## Deployment Structure

```
deploy/
├── vps/           # Gateway deployment files
├── home/          # Home Agent deployment files  
└── client/        # Client Agent deployment files
```

## Usage

1. Build binaries: `make build`
2. Copy appropriate binaries and configs to target machines
3. Configure and start services

See main README.md for detailed deployment instructions.
