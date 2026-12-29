# Keep Calendars in Step

Shows what is on one Google calendar on the others, so nobody books over it. Each calendar has its own sign-in, so a
personal account and a work account can be used together. No AI is involved.

```yaml
type: dagster_community_components.CalendarSyncComponent
attributes:
  asset_name: calendars_in_step
  connections: [personal_calendar, work_calendar]
  show: busy
```

Run it on a schedule, such as every 15 minutes (`cron_schedule`). Each run compares the calendars and writes only what
is different.

## What it does

- A new event gets a copy on the other calendars. When the event moves, changes, is cancelled or declined, its copy follows.
- `show: busy` (the default) copies only the time: the title is "Busy", and nothing else about the event leaves its calendar.
  `title` copies the title too, and `details` also the description and place. Who was invited is never copied.
- `copy_into` limits which calendars get copies, for a sync that goes one way.
- A meeting that is on both calendars already, because both accounts were invited, isn't doubled.
- Left out: events shown as Free, events you declined, all-day events (each has a setting), working locations and birthdays.

## What it never does

- Change or remove an event it didn't make. Its copies carry a mark that only programs see.
- Copy a copy, its own or another sync's.
- Invite or email anyone.
- Remove copies because a calendar couldn't be read. All of them are read first, and the run stops if one fails.

`demo_mode: true` works out what would change and changes nothing. Start with that.

## Signing in

Each name in `connections` is a `hosted_mcp_server` signed in to `https://calendarmcp.googleapis.com/mcp/v1`, the same
sign-in agents use. It has to be allowed to make changes, not only to look. The Google Calendar API has to be on in the
Google Cloud project it signs in with. In a project on Dagster+, use `token_store: state` there.

Without a sign-in, `key_files` takes a service account's key file for a calendar that is shared with that account:

```yaml
  connections: [work_calendar, team_calendar]
  key_files: {team_calendar: keys/calendar.json}
  calendar_ids: {team_calendar: team@group.calendar.google.com}
```

## Good to know

- Copies are recognised by `asset_name`. After renaming it, the copies from before stay where they are.
- When a calendar is taken off the list, its copies on the others go away at the next run. Copies on that calendar itself stay.
- A company can block outside programs from its Google accounts. Then the work account needs its administrator's approval.
- It hasn't been run against real calendars yet: the tests use a made-up Google Calendar.
