# Website Security Check

Looks at your own websites from the outside, and lists what an attacker would notice first. Run it every night, and it says what is new and what is fixed since the last time.

It only looks: about a dozen ordinary page requests for each site. It never logs in, fills in a form, guesses a password or tries to get in. It is no replacement for a real security test by a person.

**Only check sites you own, or whose owner lets you.** It doesn't run until `i_may_check_these` is on.

## Usage

```yaml
type: dagster_community_components.WebsiteSecurityCheckComponent
attributes:
  asset_name: website_check
  sites:
    - www.example.com
  i_may_check_these: true
```

## What it looks at

- Whether the site is protected (https), and also works without
- A certificate that is wrong, or runs out soon
- Missing browser protections (HSTS, Content-Security-Policy, frames, file types)
- Cookies that can leak
- Whether other sites can read this one as a signed-in visitor
- Files that shouldn't be public: settings (`.env`), code history (`.git`), database copies. It only notes that such a file is there, never what is in it
- Software versions the site gives away

## Output

A table with one row for each finding: `what_to_do` (`New since last time`, `Fix this first`, `Can wait`, `Couldn't look`, `Fixed`), `site`, `status` (`new`, `still there`, `fixed`, or `couldn't look` when the site was down), `severity` (`high`, `medium`, `low`), `finding`, `what_it_means`, `how_to_fix`, `seen_at`, `first_seen`, `finding_id`. A site without findings has no rows.

What it found the last time is read from the asset's own history in Dagster, so it needs no database. One site being down doesn't stop the others.
