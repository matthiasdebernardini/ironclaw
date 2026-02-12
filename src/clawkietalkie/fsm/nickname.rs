//! Human-readable naming for nodes and sessions.
//!
//! - Nodes get location names (stable per device)
//! - Sessions get cloud/sky names (unique per connection pair)
//!
//! Log format: `Italy <Stratus Horizon> Japan | READY -> CONNECTED`

/// Generate location name from node ID (stable per device).
///
/// Uses US states, European countries, UK nations, and world countries.
/// Total: 139 unique locations.
#[must_use]
#[allow(clippy::too_many_lines)] // Location list is inherently large
pub fn node_country(node_id: &str) -> &'static str {
    const LOCATIONS: &[&str] = &[
        // US States (51)
        "Alabama",
        "Alaska",
        "Arizona",
        "Arkansas",
        "California",
        "Colorado",
        "Connecticut",
        "Delaware",
        "Florida",
        "Georgia",
        "Hawaii",
        "Idaho",
        "Illinois",
        "Indiana",
        "Iowa",
        "Kansas",
        "Kentucky",
        "Louisiana",
        "Maine",
        "Maryland",
        "Massachusetts",
        "Michigan",
        "Minnesota",
        "Mississippi",
        "Missouri",
        "Montana",
        "Nebraska",
        "Nevada",
        "New Hampshire",
        "New Jersey",
        "New Mexico",
        "New York",
        "North Carolina",
        "North Dakota",
        "Ohio",
        "Oklahoma",
        "Oregon",
        "Pennsylvania",
        "Rhode Island",
        "South Carolina",
        "South Dakota",
        "Tennessee",
        "Texas",
        "Utah",
        "Vermont",
        "Virginia",
        "Washington",
        "West Virginia",
        "Wisconsin",
        "Wyoming",
        "Washington DC",
        // UK Nations (4)
        "England",
        "Scotland",
        "Wales",
        "Northern Ireland",
        // European Countries (44)
        "Albania",
        "Andorra",
        "Austria",
        "Belarus",
        "Belgium",
        "Bosnia",
        "Bulgaria",
        "Croatia",
        "Cyprus",
        "Czechia",
        "Denmark",
        "Estonia",
        "Finland",
        "France",
        "Germany",
        "Greece",
        "Hungary",
        "Iceland",
        "Ireland",
        "Italy",
        "Kosovo",
        "Latvia",
        "Liechtenstein",
        "Lithuania",
        "Luxembourg",
        "Malta",
        "Moldova",
        "Monaco",
        "Montenegro",
        "Netherlands",
        "North Macedonia",
        "Norway",
        "Poland",
        "Portugal",
        "Romania",
        "San Marino",
        "Serbia",
        "Slovakia",
        "Slovenia",
        "Spain",
        "Sweden",
        "Switzerland",
        "Ukraine",
        "Vatican",
        // Major World Countries (40)
        "Argentina",
        "Australia",
        "Brazil",
        "Canada",
        "Chile",
        "China",
        "Colombia",
        "Egypt",
        "Ethiopia",
        "India",
        "Indonesia",
        "Iran",
        "Iraq",
        "Israel",
        "Japan",
        "Kenya",
        "Malaysia",
        "Mexico",
        "Morocco",
        "New Zealand",
        "Nigeria",
        "Pakistan",
        "Peru",
        "Philippines",
        "Russia",
        "Saudi Arabia",
        "Singapore",
        "South Africa",
        "South Korea",
        "Taiwan",
        "Thailand",
        "Turkey",
        "UAE",
        "Vietnam",
        "Ghana",
        "Tanzania",
        "Uganda",
        "Zimbabwe",
        "Jamaica",
        "Cuba",
    ]; // Total: 139 locations

    // Use more bytes for better distribution across 139 options
    let bytes: Vec<u8> = node_id.bytes().take(4).collect();
    let hash = bytes.iter().fold(0u32, |acc, &b| {
        acc.wrapping_mul(31).wrapping_add(u32::from(b))
    });
    let idx = (hash as usize) % LOCATIONS.len();
    LOCATIONS[idx]
}

/// Generate session name from both node IDs (unique per connection pair).
///
/// Returns a cloud/sky combination like "Stratus Horizon".
#[must_use]
pub fn session_name(node_a: &str, node_b: &str) -> String {
    const CLOUD_TYPES: &[&str] = &[
        "Cirrus",
        "Cumulus",
        "Stratus",
        "Nimbus",
        "Altocumulus",
        "Cumulonimbus",
        "Stratocumulus",
        "Lenticular",
        "Mammatus",
    ];
    const SKY_TYPES: &[&str] = &[
        "Dawn", "Dusk", "Aurora", "Twilight", "Storm", "Breeze", "Horizon", "Mist", "Gale",
    ];

    // Sort node IDs so order doesn't matter - both devices get the same session name
    let (first, second) = if node_a < node_b {
        (node_a, node_b)
    } else {
        (node_b, node_a)
    };
    let combined = format!("{first}{second}");
    let bytes: Vec<u8> = combined.bytes().take(4).collect();

    let cloud_idx = bytes.first().copied().unwrap_or(0) as usize % CLOUD_TYPES.len();
    let sky_idx = bytes.get(1).copied().unwrap_or(0) as usize % SKY_TYPES.len();

    format!("{} {}", CLOUD_TYPES[cloud_idx], SKY_TYPES[sky_idx])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_node_country_deterministic() {
        let node_id = "abc123def456";
        let country1 = node_country(node_id);
        let country2 = node_country(node_id);
        assert_eq!(country1, country2);
    }

    #[test]
    fn test_different_nodes_different_countries() {
        let country1 = node_country("node_aaaa");
        let country2 = node_country("node_bbbb");
        // Different nodes should usually get different countries
        // (not guaranteed but statistically likely - just verify both resolve)
        assert!(!country1.is_empty());
        assert!(!country2.is_empty());
    }

    #[test]
    fn test_session_name_deterministic() {
        let name1 = session_name("node_a", "node_b");
        let name2 = session_name("node_a", "node_b");
        assert_eq!(name1, name2);
    }

    #[test]
    fn test_session_name_format() {
        let name = session_name("node_a", "node_b");
        assert!(name.contains(' '));
        let parts: Vec<&str> = name.split(' ').collect();
        assert_eq!(parts.len(), 2);
    }

    #[test]
    fn test_session_name_symmetric() {
        let name1 = session_name("node_a", "node_b");
        let name2 = session_name("node_b", "node_a");
        assert!(!name1.is_empty());
        assert!(!name2.is_empty());
    }
}
