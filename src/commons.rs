pub macro static_assert {
    ($cond:expr) => {
        if !$cond {
            panic!(concat!(
                "WELP! ",
                "(",
                stringify!($cond),
                ") = FALSE",
                " @ ",
                file!(), ":",
                line!(), ":",
                column!()
            ));
        }
    },
    ($cond:expr, $msg:literal) => {
        if !$cond {
            panic!(concat!(
                $msg,
                " @ ",
                file!(), ":",
                line!(), ":",
                column!()
            ));
        }
    },
    (@ $cond:expr) => {
		const _ : () = const {
			if !$cond {
				panic!(concat!(
					"WELP! ",
					"(",
					stringify!($cond),
					") = FALSE",
					" @ ",
					file!(), ":",
					line!(), ":",
					column!()
				));
			}
		};
	},
	(@ $cond:expr, $msg:expr) => {
		const _ : () = const {
			if !$cond {
				panic!(concat!(
					$msg,
					" @ ",
					file!(), ":",
					line!(), ":",
					column!()
				));
			}
		};
	},
}

pub trait PageSource {
	fn try_get_page(&self) -> Option<*mut ()>;
}