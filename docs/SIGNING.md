# Signing the two downloads

The downloads are not signed. They work, but each computer objects the first time. This is what it takes to change that. Prices are from December 2026.

## What to buy

| | Mac | Windows |
|---|---|---|
| What | [Apple Developer Program](https://developer.apple.com/programs/) | [Azure Artifact Signing](https://learn.microsoft.com/en-us/azure/artifact-signing/quickstart), Basic |
| Price | 99 USD a year | 9.99 USD a month |
| Who can | Any adult with an Apple Account and a photo ID | One person: only in the USA or Canada. Companies: also in the EU, the UK and some other countries |
| Alternative | None | [Certum Open Source](https://shop.certum.eu/open-source-code-signing-on-simplysign.html), from about 49 EUR a year, or [SignPath Foundation](https://signpath.org/terms), free for accepted projects. Both need changes to `release.yml` |

Buy the Mac one first. It changes the most for people.

## What changes for the person who downloads

- **Mac.** The way through System Settings is gone. The Mac asks once whether to open a program from the internet, with an **Open** button. Permissions such as Full Disk Access should also survive an update, which they probably do not today.
- **Windows.** The question names a publisher, and Smart App Control no longer blocks the program. "Windows protected your PC" still appears until enough people have installed it, which Microsoft says can take weeks and hundreds of installs.

## Where the secrets go

On GitHub: Settings, Environments, `release`. The signing steps in `release.yml` start by themselves when these exist.

- **Mac, secrets.** Create a *Developer ID Application* certificate and export it as a .p12 file: `MACOS_CERT_P12_BASE64` (the file, from `base64 -i cert.p12`) and `MACOS_CERT_PASSWORD`. Create a *Team* API key in App Store Connect: `AC_API_KEY_P8_BASE64` (the .p8 file, also as base64), `AC_API_KEY_ID` and `AC_API_ISSUER_ID`.
- **Windows, secrets.** `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_SUBSCRIPTION_ID`.
- **Windows, variables.** `SIGNING_ENDPOINT`, `SIGNING_ACCOUNT`, `SIGNING_PROFILE`.
- **Windows, in Azure.** Give the app the role *Artifact Signing Certificate Profile Signer* and a [federated credential](https://github.com/Azure/artifact-signing-action/blob/main/docs/OIDC.md) for the GitHub environment `release`. No password is stored.

After the first signed release, shorten the steps in `README.md` and `installer/release-notes.md`.

## What stays the same

- The names of the downloads, how they are built and tested, and what the program does.
- The Mac still asks before green2blue may read an iPhone backup.
- Never change the bundle identifier in `green2blue.spec` or the `AppId` in `installer/windows.iss`. Updates and permissions depend on them.
