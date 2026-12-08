use polars::prelude::*;
use std::fs;
use std::path::Path;
use chrono::{NaiveDate, NaiveTime};
use regex::Regex;

/// Lit tous les fichiers CSV d'un dossier dont le nom suit la nomenclature :
/// `nom_AAAA_MM_JJ_HH_MM_SS.csv`
/// Agrège chaque CSV dans un DataFrame Polars et ajoute la colonne technique
/// `object_timestamp` extraite du nom de fichier.
pub fn aggregate_csv_with_timestamp(folder: &str) -> PolarsResult<DataFrame> {
    println!("[INFO] Début de la fonction aggregate_csv_with_timestamp");
    println!("[INFO] Dossier cible : {}", folder);

    let path = Path::new(folder);
    if !path.exists() {
        println!("[ERROR] Le dossier n'existe pas : {}", folder);
        return Err(PolarsError::ComputeError(
            format!("Dossier introuvable : {}", folder).into(),
        ));
    }
    if !path.is_dir() {
        println!("[ERROR] Le chemin n'est pas un dossier : {}", folder);
        return Err(PolarsError::ComputeError(
            format!("Le chemin n'est pas un dossier : {}", folder).into(),
        ));
    }

    println!("[INFO] Lecture du contenu du dossier...");
    let entries = match fs::read_dir(path) {
        Ok(e) => e,
        Err(e) => {
            println!("[ERROR] Impossible de lire le dossier : {}", e);
            return Err(PolarsError::ComputeError(
                format!("Erreur lecture dossier : {}", e).into(),
            ));
        }
    };

    let re = Regex::new(r"_(\d{4})_(\d{2})_(\d{2})_(\d{2})_(\d{2})_(\d{2})\.csv$")
        .expect("Regex invalide");

    let mut dataframes: Vec<DataFrame> = Vec::new();
    let mut file_count = 0;
    let mut skipped_count = 0;

    for entry in entries {
        let entry = match entry {
            Ok(e) => e,
            Err(e) => {
                println!("[WARN] Entrée illisible : {}", e);
                skipped_count += 1;
                continue;
            }
        };

        let file_path = entry.path();
        let file_name = match file_path.file_name().and_then(|n| n.to_str()) {
            Some(n) => n.to_string(),
            None => {
                println!("[WARN] Nom de fichier non UTF-8, skip");
                skipped_count += 1;
                continue;
            }
        };

        println!("[DEBUG] Fichier trouvé : {}", file_name);

        if !file_name.to_lowercase().ends_with(".csv") {
            println!("[DEBUG] Pas un CSV, skip : {}", file_name);
            skipped_count += 1;
            continue;
        }

        let caps = match re.captures(&file_name) {
            Some(c) => c,
            None => {
                println!("[WARN] Nomenclature incorrecte, skip : {}", file_name);
                skipped_count += 1;
                continue;
            }
        };

        let year: i32 = caps[1].parse().unwrap_or(0);
        let month: u32 = caps[2].parse().unwrap_or(0);
        let day: u32 = caps[3].parse().unwrap_or(0);
        let hour: u32 = caps[4].parse().unwrap_or(0);
        let min: u32 = caps[5].parse().unwrap_or(0);
        let sec: u32 = caps[6].parse().unwrap_or(0);

        println!(
            "[DEBUG] Timestamp extrait → {}-{:02}-{:02} {:02}:{:02}:{:02}",
            year, month, day, hour, min, sec
        );

        let naive_dt = match NaiveDate::from_ymd_opt(year, month, day)
            .and_then(|d| NaiveTime::from_hms_opt(hour, min, sec).map(|t| d.and_time(t)))
        {
            Some(dt) => dt,
            None => {
                println!("[ERROR] Date/heure invalide dans le nom : {}", file_name);
                skipped_count += 1;
                continue;
            }
        };

        let timestamp_str = naive_dt.format("%Y-%m-%d %H:%M:%S").to_string();
        println!("[DEBUG] object_timestamp qui sera ajouté : {}", timestamp_str);

        // ---------- Lecture CSV (API Polars récente) ----------
        println!("[INFO] Lecture du CSV : {}", file_path.display());

        let df_result = CsvReadOptions::default()
            .with_has_header(true)
            .try_into_reader_with_file_path(Some(file_path.clone()))
            .and_then(|reader| reader.finish());

        let mut df = match df_result {
            Ok(df) => df,
            Err(e) => {
                println!("[ERROR] Erreur de parsing CSV pour {} : {}", file_name, e);
                skipped_count += 1;
                continue;
            }
        };

        println!("[DEBUG] Shape avant ajout colonne : {:?}", df.shape());
        println!("[DEBUG] Colonnes : {:?}", df.get_column_names());

        // Ajout de la colonne object_timestamp
        let height = df.height();
        let ts_series = Series::new("object_timestamp".into(), vec![timestamp_str; height]);
        df.with_column(ts_series.into())?;
        println!("[DEBUG] Shape après ajout colonne : {:?}", df.shape());
        println!("[INFO] DataFrame prêt pour agrégation ({} lignes)", df.height());

        dataframes.push(df);
        file_count += 1;
    }

    println!("[INFO] Fichiers traités avec succès : {}", file_count);
    println!("[INFO] Fichiers ignorés : {}", skipped_count);

    if dataframes.is_empty() {
        println!("[WARN] Aucun DataFrame valide trouvé, retour d'un DataFrame vide");
        return Ok(DataFrame::empty());
    }

    // Concaténation avec vstack (compatible toutes versions)
    println!("[INFO] Concaténation de {} DataFrames...", dataframes.len());
    let mut result = dataframes.remove(0);
    for df in dataframes {
        result.vstack_mut(&df)?;
    }

    println!("[INFO] DataFrame final shape : {:?}", result.shape());
    println!("[INFO] Colonnes finales : {:?}", result.get_column_names());
    println!("[INFO] Fin de la fonction aggregate_csv_with_timestamp");

    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;
    use std::io::Write;
    use tempfile::tempdir;

    fn create_csv(dir: &Path, name: &str, content: &str) {
        let path = dir.join(name);
        let mut f = File::create(&path).unwrap();
        f.write_all(content.as_bytes()).unwrap();
        println!("[TEST] Fichier créé : {}", path.display());
    }

    fn sample_csv_content() -> &'static str {
        "id,name,value\n1,Alice,10.5\n2,Bob,20.0\n3,Charlie,15.75\n"
    }

    #[test]
    fn test_01_dossier_inexistant() {
        println!("\n=== TEST 01 : dossier inexistant ===");
        let result = aggregate_csv_with_timestamp("/chemin/qui/nexiste/pas");
        assert!(result.is_err());
    }

    #[test]
    fn test_02_chemin_est_un_fichier() {
        println!("\n=== TEST 02 : chemin est un fichier ===");
        let dir = tempdir().unwrap();
        let file_path = dir.path().join("fichier.txt");
        File::create(&file_path).unwrap();
        let result = aggregate_csv_with_timestamp(file_path.to_str().unwrap());
        assert!(result.is_err());
    }

    #[test]
    fn test_03_dossier_vide() {
        println!("\n=== TEST 03 : dossier vide ===");
        let dir = tempdir().unwrap();
        let result = aggregate_csv_with_timestamp(dir.path().to_str().unwrap()).unwrap();
        assert_eq!(result.height(), 0);
        assert_eq!(result.width(), 0);
    }

    #[test]
    fn test_04_fichier_sans_extension_csv() {
        println!("\n=== TEST 04 : fichier sans extension .csv ===");
        let dir = tempdir().unwrap();
        create_csv(dir.path(), "data_2024_01_15_10_30_00.txt", sample_csv_content());
        let result = aggregate_csv_with_timestamp(dir.path().to_str().unwrap()).unwrap();
        assert_eq!(result.height(), 0);
    }

    #[test]
    fn test_05_nomenclature_incorrecte() {
        println!("\n=== TEST 05 : nomenclature incorrecte ===");
        let dir = tempdir().unwrap();
        create_csv(dir.path(), "mauvais_nom.csv", sample_csv_content());
        create_csv(dir.path(), "data_2024_01_15.csv", sample_csv_content());
        let result = aggregate_csv_with_timestamp(dir.path().to_str().unwrap()).unwrap();
        assert_eq!(result.height(), 0);
    }

    #[test]
    fn test_06_un_seul_fichier_valide() {
        println!("\n=== TEST 06 : un seul fichier valide ===");
        let dir = tempdir().unwrap();
        create_csv(
            dir.path(),
            "ventes_2024_03_12_14_25_30.csv",
            sample_csv_content(),
        );
        let df = aggregate_csv_with_timestamp(dir.path().to_str().unwrap()).unwrap();
        assert_eq!(df.height(), 3);
        assert!(df.column("object_timestamp").is_ok());
        let ts = df.column("object_timestamp").unwrap().str().unwrap().get(0).unwrap();
        assert_eq!(ts, "2024-03-12 14:25:30");
    }

    #[test]
    fn test_07_plusieurs_fichiers_valides() {
        println!("\n=== TEST 07 : plusieurs fichiers valides ===");
        let dir = tempdir().unwrap();
        create_csv(dir.path(), "a_2024_01_01_00_00_00.csv", sample_csv_content());
        create_csv(dir.path(), "b_2024_02_02_12_30_45.csv", sample_csv_content());
        create_csv(dir.path(), "c_2024_03_03_23_59_59.csv", sample_csv_content());
        let df = aggregate_csv_with_timestamp(dir.path().to_str().unwrap()).unwrap();
        assert_eq!(df.height(), 9);
        assert_eq!(df.column("object_timestamp").unwrap().len(), 9);
    }

    #[test]
    fn test_08_melange_fichiers_valides_et_invalides() {
        println!("\n=== TEST 08 : mélange valides / invalides ===");
        let dir = tempdir().unwrap();
        create_csv(dir.path(), "ok_2024_05_20_08_15_00.csv", sample_csv_content());
        create_csv(dir.path(), "mauvais.csv", sample_csv_content());
        create_csv(dir.path(), "aussi_ok_2023_11_30_18_00_00.csv", sample_csv_content());
        create_csv(dir.path(), "pas_csv_2024_01_01_00_00_00.txt", sample_csv_content());
        let df = aggregate_csv_with_timestamp(dir.path().to_str().unwrap()).unwrap();
        assert_eq!(df.height(), 6);
    }

    #[test]
    fn test_09_date_invalide_dans_nom() {
        println!("\n=== TEST 09 : date invalide (mois 13) ===");
        let dir = tempdir().unwrap();
        create_csv(dir.path(), "bad_2024_13_01_10_00_00.csv", sample_csv_content());
        let df = aggregate_csv_with_timestamp(dir.path().to_str().unwrap()).unwrap();
        assert_eq!(df.height(), 0);
    }

    #[test]
    fn test_10_heure_invalide() {
        println!("\n=== TEST 10 : heure invalide (25h) ===");
        let dir = tempdir().unwrap();
        create_csv(dir.path(), "bad_2024_01_01_25_00_00.csv", sample_csv_content());
        let df = aggregate_csv_with_timestamp(dir.path().to_str().unwrap()).unwrap();
        assert_eq!(df.height(), 0);
    }

    #[test]
    fn test_11_colonne_object_timestamp_existe() {
        println!("\n=== TEST 11 : présence de la colonne object_timestamp ===");
        let dir = tempdir().unwrap();
        create_csv(dir.path(), "test_2025_06_15_09_45_12.csv", sample_csv_content());
        let df = aggregate_csv_with_timestamp(dir.path().to_str().unwrap()).unwrap();
        
        // Correction Polars 0.55
        let columns: Vec<String> = df.get_column_names().iter().map(|s| s.to_string()).collect();
        assert!(columns.contains(&"object_timestamp".to_string()));
    }

    #[test]
    fn test_14_nom_avec_underscores_multiples() {
        println!("\n=== TEST 14 : nom avec plusieurs underscores ===");
        let dir = tempdir().unwrap();
        create_csv(
            dir.path(),
            "mon_fichier_complexe_v2_2024_09_21_11_22_33.csv",
            sample_csv_content(),
        );
        let df = aggregate_csv_with_timestamp(dir.path().to_str().unwrap()).unwrap();
        assert_eq!(df.height(), 3);
        let ts = df.column("object_timestamp").unwrap().str().unwrap().get(0).unwrap();
        assert_eq!(ts, "2024-09-21 11:22:33");
    }

    #[test]
    fn test_15_ordre_des_colonnes_et_shape() {
        println!("\n=== TEST 15 : shape et présence des colonnes d'origine ===");
        let dir = tempdir().unwrap();
        create_csv(dir.path(), "check_2024_12_31_23_59_59.csv", sample_csv_content());
        let df = aggregate_csv_with_timestamp(dir.path().to_str().unwrap()).unwrap();
        assert_eq!(df.height(), 3);
        assert_eq!(df.width(), 4);
        assert!(df.column("id").is_ok());
        assert!(df.column("name").is_ok());
        assert!(df.column("value").is_ok());
        assert!(df.column("object_timestamp").is_ok());
    }
}