# B01 pinned source layouts

Verified December 7, 2026 against these official codebooks and the three committed samples. Field names below are stable parser aliases for headerless positions, including `SQLDATE` for the Events Day field and `V2Tone` for the GKG V1.5TONE field. GKG version prefixes are normalized in aliases.

- [GDELT-Event_Codebook-V2.0.pdf](https://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf) - SHA-256 `188af2a3f24ca664552a45fc8940d535b93b4c53022e7780ae29fb1cb874477f`
- [GDELT-Global_Knowledge_Graph_Codebook-V2.1.pdf](https://data.gdeltproject.org/documentation/GDELT-Global_Knowledge_Graph_Codebook-V2.1.pdf) - SHA-256 `64062c0173a5b97180c0cbdb8b858715d03d4c8a1ebbc9956e6db80dd376281f`

The codebooks describe schemas, not this project's required-field policy. Required fields below are an explicit B01 project policy: trustworthy event/document identity and timestamps, with GKG DATE=0 retained as the provider-documented unknown-date sentinel. Other invalid scalar values become null with field-level reasons; they do not reject the entire source record. Numeric fields are finite; integer values are signed 64-bit; identifiers remain strings. Leading-zero CAMEO and geographic codes are never converted to numbers. Blank source strings remain intact in `source_fields`, even when their typed value is null.

`source_values` types every top-level scalar while keeping complex GKG columns as original strings except for its seven tone components. Theme IDs are tokenized/deduplicated and location tokens retained without region expansion. Nested field semantics, theme selection, and article-region eligibility remain B05. Countries and cells remain explicitly not normalized until B03; Mention joins remain not evaluated until B02.

Source collections use `gdelt:collection:<number>`, not source hostnames. The same collection/identifier hashes to the same document key across Mentions and GKG. Full document observation selection/deduplication remains B02.

Timestamp distinction: Events uses DATEADDED for source availability and SQLDATE for occurrence; Mentions uses MentionTimeDate and retains EventTimeDate separately. GKG DATE is the source report/publication timestamp, not event occurrence. The draft availability rule takes the later source timestamp or Bronze release slot. DATE=0 yields a null report time and an explicit sentinel reason, with the Bronze slot supplying the proxy. This rule remains a proposed methodology choice, not a claim of historical first-seen time.

## events: 61 fields

| Position | Parser field | Type | Required | Bounds / sentinel |
| --- | --- | --- | --- | --- |
| 1 | `GLOBALEVENTID` | id | yes | - |
| 2 | `SQLDATE` | date | yes | - |
| 3 | `MonthYear` | month | no | - |
| 4 | `Year` | int | no | >= 1, <= 9999 |
| 5 | `FractionDate` | float | no | >= 0, <= 10000 |
| 6 | `Actor1Code` | string | no | - |
| 7 | `Actor1Name` | string | no | - |
| 8 | `Actor1CountryCode` | string | no | - |
| 9 | `Actor1KnownGroupCode` | string | no | - |
| 10 | `Actor1EthnicCode` | string | no | - |
| 11 | `Actor1Religion1Code` | string | no | - |
| 12 | `Actor1Religion2Code` | string | no | - |
| 13 | `Actor1Type1Code` | string | no | - |
| 14 | `Actor1Type2Code` | string | no | - |
| 15 | `Actor1Type3Code` | string | no | - |
| 16 | `Actor2Code` | string | no | - |
| 17 | `Actor2Name` | string | no | - |
| 18 | `Actor2CountryCode` | string | no | - |
| 19 | `Actor2KnownGroupCode` | string | no | - |
| 20 | `Actor2EthnicCode` | string | no | - |
| 21 | `Actor2Religion1Code` | string | no | - |
| 22 | `Actor2Religion2Code` | string | no | - |
| 23 | `Actor2Type1Code` | string | no | - |
| 24 | `Actor2Type2Code` | string | no | - |
| 25 | `Actor2Type3Code` | string | no | - |
| 26 | `IsRootEvent` | int | no | >= 0, <= 1 |
| 27 | `EventCode` | string | no | pattern `[0-9]{2,4}` |
| 28 | `EventBaseCode` | string | no | pattern `[0-9]{2,3}` |
| 29 | `EventRootCode` | string | no | pattern `[0-9]{2}` |
| 30 | `QuadClass` | int | no | >= 1, <= 4 |
| 31 | `GoldsteinScale` | float | no | >= -10, <= 10 |
| 32 | `NumMentions` | int | no | >= 0 |
| 33 | `NumSources` | int | no | >= 0 |
| 34 | `NumArticles` | int | no | >= 0 |
| 35 | `AvgTone` | float | no | >= -100, <= 100 |
| 36 | `Actor1Geo_Type` | int | no | >= 0, <= 5 |
| 37 | `Actor1Geo_FullName` | string | no | - |
| 38 | `Actor1Geo_CountryCode` | string | no | - |
| 39 | `Actor1Geo_ADM1Code` | string | no | - |
| 40 | `Actor1Geo_ADM2Code` | string | no | - |
| 41 | `Actor1Geo_Lat` | float | no | >= -90, <= 90 |
| 42 | `Actor1Geo_Long` | float | no | >= -180, <= 180 |
| 43 | `Actor1Geo_FeatureID` | string | no | - |
| 44 | `Actor2Geo_Type` | int | no | >= 0, <= 5 |
| 45 | `Actor2Geo_FullName` | string | no | - |
| 46 | `Actor2Geo_CountryCode` | string | no | - |
| 47 | `Actor2Geo_ADM1Code` | string | no | - |
| 48 | `Actor2Geo_ADM2Code` | string | no | - |
| 49 | `Actor2Geo_Lat` | float | no | >= -90, <= 90 |
| 50 | `Actor2Geo_Long` | float | no | >= -180, <= 180 |
| 51 | `Actor2Geo_FeatureID` | string | no | - |
| 52 | `ActionGeo_Type` | int | no | >= 0, <= 5 |
| 53 | `ActionGeo_FullName` | string | no | - |
| 54 | `ActionGeo_CountryCode` | string | no | - |
| 55 | `ActionGeo_ADM1Code` | string | no | - |
| 56 | `ActionGeo_ADM2Code` | string | no | - |
| 57 | `ActionGeo_Lat` | float | no | >= -90, <= 90 |
| 58 | `ActionGeo_Long` | float | no | >= -180, <= 180 |
| 59 | `ActionGeo_FeatureID` | string | no | - |
| 60 | `DATEADDED` | timestamp | yes | - |
| 61 | `SOURCEURL` | string | no | - |

## mentions: 16 fields

| Position | Parser field | Type | Required | Bounds / sentinel |
| --- | --- | --- | --- | --- |
| 1 | `GLOBALEVENTID` | id | yes | - |
| 2 | `EventTimeDate` | timestamp | yes | - |
| 3 | `MentionTimeDate` | timestamp | yes | - |
| 4 | `MentionType` | int | yes | >= 1, <= 6 |
| 5 | `MentionSourceName` | string | no | - |
| 6 | `MentionIdentifier` | string | yes | - |
| 7 | `SentenceID` | int | no | >= 1 |
| 8 | `Actor1CharOffset` | int | no | >= 0, unknown sentinel `-1` |
| 9 | `Actor2CharOffset` | int | no | >= 0, unknown sentinel `-1` |
| 10 | `ActionCharOffset` | int | no | >= 0, unknown sentinel `-1` |
| 11 | `InRawText` | int | no | >= 0, <= 1 |
| 12 | `Confidence` | int | no | >= 10, <= 100 |
| 13 | `MentionDocLen` | int | no | >= 0 |
| 14 | `MentionDocTone` | float | no | >= -100, <= 100 |
| 15 | `MentionDocTranslationInfo` | string | no | - |
| 16 | `Extras` | string | no | - |

## gkg: 27 fields

| Position | Parser field | Type | Required | Bounds / sentinel |
| --- | --- | --- | --- | --- |
| 1 | `GKGRECORDID` | gkg_id | yes | - |
| 2 | `DATE` | timestamp | yes | unknown sentinel `0` |
| 3 | `SourceCollectionIdentifier` | int | yes | >= 1, <= 6 |
| 4 | `SourceCommonName` | string | no | - |
| 5 | `DocumentIdentifier` | string | yes | - |
| 6 | `Counts` | string | no | - |
| 7 | `V2Counts` | string | no | - |
| 8 | `Themes` | string | no | - |
| 9 | `V2Themes` | string | no | - |
| 10 | `Locations` | string | no | - |
| 11 | `V2Locations` | string | no | - |
| 12 | `Persons` | string | no | - |
| 13 | `V2Persons` | string | no | - |
| 14 | `Organizations` | string | no | - |
| 15 | `V2Organizations` | string | no | - |
| 16 | `V2Tone` | tone_vector | no | - |
| 17 | `Dates` | string | no | - |
| 18 | `GCAM` | string | no | - |
| 19 | `SharingImage` | string | no | - |
| 20 | `RelatedImages` | string | no | - |
| 21 | `SocialImageEmbeds` | string | no | - |
| 22 | `SocialVideoEmbeds` | string | no | - |
| 23 | `Quotations` | string | no | - |
| 24 | `AllNames` | string | no | - |
| 25 | `Amounts` | string | no | - |
| 26 | `TranslationInfo` | string | no | - |
| 27 | `Extras` | string | no | - |
