//! cadence — cron CLI.

use cadence::{Cron, DateTime};
use std::env;
use std::process;

fn main() {
    let args: Vec<String> = env::args().skip(1).collect();
    if args.is_empty() {
        usage();
        process::exit(1);
    }
    match args[0].as_str() {
        "next" => cmd_next(&args[1..]),
        "describe" | "desc" => cmd_describe(&args[1..]),
        "match" => cmd_match(&args[1..]),
        "upcoming" => cmd_upcoming(&args[1..]),
        "-h" | "--help" | "help" => usage(),
        other => {
            if other.contains('*') || other.chars().any(|c| c.is_ascii_digit()) {
                let mut rest = vec![other.to_string()];
                rest.extend(args[1..].iter().cloned());
                run_summary(&rest.join(" "));
            } else {
                eprintln!("unknown command: {}", other);
                usage();
                process::exit(1);
            }
        }
    }
}

fn parse_expr(args: &[String]) -> String {
    if args.is_empty() {
        eprintln!("missing cron expression");
        process::exit(1);
    }
    args.join(" ")
}

fn cmd_next(args: &[String]) {
    let expr = parse_expr(args);
    let cron = Cron::parse(&expr).unwrap_or_else(|e| {
        eprintln!("parse error: {}", e);
        process::exit(2);
    });
    let now = DateTime::now_utc();
    match cron.next_after(now) {
        Some(n) => println!("{}", n),
        None => {
            eprintln!("no next fire within search window");
            process::exit(1);
        }
    }
}

fn cmd_describe(args: &[String]) {
    let expr = parse_expr(args);
    let cron = Cron::parse(&expr).unwrap_or_else(|e| {
        eprintln!("parse error: {}", e);
        process::exit(2);
    });
    println!("{}", cron.describe());
}

fn cmd_match(args: &[String]) {
    let expr = parse_expr(args);
    let cron = Cron::parse(&expr).unwrap_or_else(|e| {
        eprintln!("parse error: {}", e);
        process::exit(2);
    });
    let now = DateTime::now_utc();
    if cron.matches(&now) {
        println!("yes — matches {}", now);
        process::exit(0);
    } else {
        println!("no  — does not match {}", now);
        process::exit(1);
    }
}

fn cmd_upcoming(args: &[String]) {
    let mut n = 5usize;
    let mut expr_parts = Vec::new();
    let mut i = 0;
    while i < args.len() {
        if args[i] == "-n" || args[i] == "--count" {
            i += 1;
            if i < args.len() {
                n = args[i].parse().unwrap_or(5);
            }
        } else {
            expr_parts.push(args[i].clone());
        }
        i += 1;
    }
    let expr = expr_parts.join(" ");
    if expr.is_empty() {
        eprintln!("missing cron expression");
        process::exit(1);
    }
    let cron = Cron::parse(&expr).unwrap_or_else(|e| {
        eprintln!("parse error: {}", e);
        process::exit(2);
    });
    let now = DateTime::now_utc();
    for t in cron.upcoming(now, n) {
        println!("{}", t);
    }
}

fn run_summary(expr: &str) {
    let cron = Cron::parse(expr).unwrap_or_else(|e| {
        eprintln!("parse error: {}", e);
        process::exit(2);
    });
    println!("expr:    {}", cron.source);
    println!("meaning: {}", cron.describe());
    let now = DateTime::now_utc();
    println!("now:     {}", now);
    if let Some(n) = cron.next_after(now) {
        println!("next:    {}", n);
    }
    println!("upcoming:");
    for t in cron.upcoming(now, 5) {
        println!("  {}", t);
    }
}

fn usage() {
    eprintln!(
        "\x1b[1mcadence\x1b[0m — cron expressions & next-fire\n\n\
         \x1b[1mUsage:\x1b[0m\n\
           cadence <expr>                 summary\n\
           cadence next <expr>            next fire after now (UTC)\n\
           cadence upcoming <expr> [-n N] next N fires\n\
           cadence describe <expr>        plain-English meaning\n\
           cadence match <expr>           does it match now?\n\n\
         \x1b[1mExpr:\x1b[0m  min hour dom month dow\n\
           * * * * *         every minute\n\
           */15 * * * *      every 15 minutes\n\
           30 9 * * MON-FRI  09:30 on weekdays\n\n\
         Zero dependencies. Pure Rust."
    );
}
