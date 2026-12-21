#!/usr/bin/env python3

import os
import tempfile
import time
import unittest

from tests import common, config


class TestDFIND(common.TestCase):
    """Tests for dfind"""

    def setUp(self):
        # set up unique directory information for this test
        self.path = os.path.join(
            config.test_dir,
            self.__class__.__name__,
            f"{self._testMethodName}",
        )
        self.file1_path = os.path.join(self.path, "file1")
        self.file2_path = os.path.join(self.path, "file2")
        self.file3_path = os.path.join(self.path, "file3")
        self.output_filepath = os.path.join(self.path, "output")

    def test_find_by_size(self):
        """Find all entries less than 1MB"""

        # set up directories/files to test on
        common.create_empty_directories(self.path)
        self.run_local_successfully(
            "dd",
            "if=/dev/urandom",
            f"of={self.file1_path}",
            "bs=1K",
            "count=1",
        )
        self.run_local_successfully(
            "dd",
            "if=/dev/urandom",
            f"of={self.file2_path}",
            "bs=1M",
            "count=1",
        )
        self.run_local_successfully(
            "dd",
            "if=/dev/urandom",
            f"of={self.file3_path}",
            "bs=1K",
            "count=1",
        )

        # run dfind
        dfind_result = self.run_distributed_successfully(
            "dfind",
            "--text",
            "--output", self.output_filepath,
            "--size", "-1MB",
            self.path,
        )

        # CHECK: only file2 not reported
        output = common.get_output_file_list(self.output_filepath)
        self.assertIn(self.path, output, msg="Expected file was not reported.")
        self.assertIn(
            self.file1_path, output, msg="Expected file was not reported."
        )
        self.assertIn(
            self.file3_path, output, msg="Expected file was not reported."
        )
        self.assertNotIn(
            self.file2_path, output, msg="Unexpected file was reported."
        )

    def test_find_by_modification_time(self):
        """Find all files not changed in the past 30 days"""

        # set up directories/files to test on
        common.create_empty_files(
            self.file1_path, self.file2_path, self.file3_path
        )
        now_ns = time.time_ns()
        os.utime(self.file1_path, ns=(now_ns, now_ns - days_to_ns(40)))
        os.utime(self.file2_path, ns=(now_ns, now_ns - days_to_ns(20)))
        os.utime(self.file3_path, ns=(now_ns, now_ns - days_to_ns(31)))

        # run dfind
        dfind_result = self.run_distributed_successfully(
            "dfind",
            "--text",
            "--output", self.output_filepath,
            "--type", "f",
            "--mtime", "+30",
            self.path,
        )

        # CHECK: file1 and file3 reported
        output = common.get_output_file_list(self.output_filepath)
        self.assertIn(
            self.file1_path, output, msg="Expected file was not reported."
        )
        self.assertIn(
            self.file3_path, output, msg="Expected file was not reported."
        )
        self.assertNotIn(
            self.path, output, msg="Unexpected file was reported."
        )
        self.assertNotIn(
            self.file2_path, output, msg="Unexpected file was reported."
        )

    def test_find_by_access_time(self):
        """Find all files accessed after another file was modified"""

        # set up directories/files to test on
        common.create_empty_files(
            self.file1_path, self.file2_path, self.file3_path
        )
        now_ns = time.time_ns()
        os.utime(
            self.file1_path,
            ns=(now_ns - days_to_ns(8), now_ns - days_to_ns(10)),
        )
        os.utime(self.file2_path, ns=(now_ns - days_to_ns(9), now_ns))
        os.utime(self.file3_path, ns=(now_ns - days_to_ns(11), now_ns))

        # run dfind
        dfind_result = self.run_distributed_successfully(
            "dfind",
            "--text",
            "--output", self.output_filepath,
            "--type", "f",
            "--anewer", self.file1_path,
            self.path,
        )

        # CHECK: file1 and file2 reported
        output = common.get_output_file_list(self.output_filepath)
        self.assertIn(
            self.file1_path, output, msg="Expected file was not reported."
        )
        self.assertIn(
            self.file2_path, output, msg="Expected file was not reported."
        )
        self.assertNotIn(
            self.path, output, msg="Unexpected file was reported."
        )
        self.assertNotIn(
            self.file3_path, output, msg="Unexpected file was reported."
        )

    def test_find_target_not_on_lustre(self):
        """Items not on Lustre never match --mdt or --ost"""

        if os.environ["MFU_ENABLE_LUSTRE"] != "ON":
            self.skipTest("Not compiled with ENABLE_LUSTRE=ON")

        common.create_empty_directories(self.path)

        # assume /tmp is not on Lustre
        with tempfile.TemporaryDirectory(dir="/tmp") as tmp_path:
            filepath = os.path.join(tmp_path, "file1")
            common.create_empty_files(filepath)

            for option in ["--mdt", "--ost"]:
                with self.subTest(option=option):
                    self.run_distributed_successfully(
                        "dfind",
                        "--text",
                        "--output", self.output_filepath,
                        option, "0",
                        tmp_path,
                    )

                    # CHECK: nothing reported
                    output = common.get_output_file_list(self.output_filepath)
                    self.assertEqual(
                        output, [], msg="Unexpected file was reported."
                    )

    def test_find_by_mdt(self):
        """Find entries on an MDT index, walking and reading a list"""

        self.skip_if_not_lustre()
        mdt0, mdt1 = self.get_two_targets("mdts")

        # create a directory with a file and a symlink on each MDT
        entries = {}
        for mdt in [mdt0, mdt1]:
            dirpath = os.path.join(self.path, f"dir{mdt}")
            filepath = os.path.join(dirpath, "file")
            linkpath = os.path.join(dirpath, "link")
            self.run_lfs_or_skip("mkdir", "-i", mdt, dirpath)
            common.create_empty_files(filepath)
            os.symlink(filepath, linkpath)
            entries[mdt] = [dirpath, filepath, linkpath]

        # write the list of entries to check --input
        input_filepath = os.path.join(self.path, "input")
        self.run_distributed_successfully(
            "dwalk", "--output", input_filepath, self.path
        )

        cases = [
            ([self.path], mdt0, [mdt0]),
            ([self.path], mdt1, [mdt1]),
            ([self.path], f"{mdt0},{mdt1}", [mdt0, mdt1]),
            (["--input", input_filepath], mdt1, [mdt1]),
        ]
        for source, value, expected_mdts in cases:
            with self.subTest(source=source, value=value):
                self.run_distributed_successfully(
                    "dfind",
                    "--text",
                    "--output", self.output_filepath,
                    "--mdt", value,
                    *source,
                )

                # CHECK: only entries on the given MDTs are reported
                output = common.get_output_file_list(self.output_filepath)
                for mdt, paths in entries.items():
                    for path in paths:
                        if mdt in expected_mdts:
                            self.assertIn(
                                path, output,
                                msg="Expected file was not reported.",
                            )
                        else:
                            self.assertNotIn(
                                path, output,
                                msg="Unexpected file was reported.",
                            )

    def test_find_by_ost(self):
        """Find files with a stripe on an OST index"""

        self.skip_if_not_lustre()
        ost0, ost1 = self.get_two_targets("osts")

        # file1 on ost0, file2 on ost1, file3 on both
        self.run_local_successfully(
            "lfs", "setstripe", "-c", "1", "-i", ost0, self.file1_path
        )
        self.run_local_successfully(
            "lfs", "setstripe", "-c", "1", "-i", ost1, self.file2_path
        )
        self.run_local_successfully(
            "lfs", "setstripe", "-c", "2", "-o", f"{ost0},{ost1}",
            self.file3_path,
        )

        files = [self.file1_path, self.file2_path, self.file3_path]
        cases = [
            (ost0, [self.file1_path, self.file3_path]),
            (ost1, [self.file2_path, self.file3_path]),
            (f"{ost0},{ost1}", files),
        ]
        for value, expected in cases:
            with self.subTest(value=value):
                self.run_distributed_successfully(
                    "dfind",
                    "--text",
                    "--output", self.output_filepath,
                    "--ost", value,
                    self.path,
                )
                output = common.get_output_file_list(self.output_filepath)

                # CHECK: only files with a stripe on the given OSTs
                # are reported, and never directories
                self.assertNotIn(
                    self.path, output, msg="Unexpected file was reported."
                )
                for path in files:
                    if path in expected:
                        self.assertIn(
                            path, output,
                            msg="Expected file was not reported.",
                        )
                    else:
                        self.assertNotIn(
                            path, output,
                            msg="Unexpected file was reported.",
                        )

    def test_find_by_ost_pfl(self):
        """Only instantiated components of a PFL file match --ost"""

        self.skip_if_not_lustre()
        ost0, ost1 = self.get_two_targets("osts")

        # first component on ost0, second on ost1 after 1MB
        self.run_lfs_or_skip(
            "setstripe",
            "-E", "1M", "-c", "1", "-i", ost0,
            "-E", "-1", "-c", "1", "-i", ost1,
            self.file1_path,
        )

        # CHECK: only the instantiated first component matches
        self.run_distributed_successfully(
            "dfind",
            "--text",
            "--output", self.output_filepath,
            "--ost", ost0,
            self.path,
        )
        output = common.get_output_file_list(self.output_filepath)
        self.assertIn(
            self.file1_path, output, msg="Expected file was not reported."
        )

        self.run_distributed_successfully(
            "dfind",
            "--text",
            "--output", self.output_filepath,
            "--ost", ost1,
            self.path,
        )
        output = common.get_output_file_list(self.output_filepath)
        self.assertNotIn(
            self.file1_path, output, msg="Unexpected file was reported."
        )

        # write past the first component to instantiate the second
        common.write_bytes(self.file1_path, bytes(2 * 1024 * 1024))

        # CHECK: both components match
        self.run_distributed_successfully(
            "dfind",
            "--text",
            "--output", self.output_filepath,
            "--ost", ost0,
            self.path,
        )
        output = common.get_output_file_list(self.output_filepath)
        self.assertIn(
            self.file1_path, output, msg="Expected file was not reported."
        )

        self.run_distributed_successfully(
            "dfind",
            "--text",
            "--output", self.output_filepath,
            "--ost", ost1,
            self.path,
        )
        output = common.get_output_file_list(self.output_filepath)
        self.assertIn(
            self.file1_path, output, msg="Expected file was not reported."
        )

    def test_find_by_ost_dom(self):
        """The data-on-MDT component of a file never matches --ost"""

        self.skip_if_not_lustre()
        ost0, ost1 = self.get_two_targets("osts")

        # first 1MB on the MDT, the rest on ost1
        self.run_lfs_or_skip(
            "setstripe",
            "-E", "1M", "-L", "mdt",
            "-E", "-1", "-c", "1", "-i", ost1,
            self.file1_path,
        )
        mdt = self.run_local_successfully(
            "lfs", "getstripe", "-m", self.file1_path
        ).stdout.strip()

        # CHECK: only the MDT component is instantiated
        self.run_distributed_successfully(
            "dfind",
            "--text",
            "--output", self.output_filepath,
            "--ost", f"{ost0},{ost1}",
            self.path,
        )
        output = common.get_output_file_list(self.output_filepath)
        self.assertNotIn(
            self.file1_path, output, msg="Unexpected file was reported."
        )

        self.run_distributed_successfully(
            "dfind",
            "--text",
            "--output", self.output_filepath,
            "--mdt", mdt,
            self.path,
        )
        output = common.get_output_file_list(self.output_filepath)
        self.assertIn(
            self.file1_path, output, msg="Expected file was not reported."
        )

        # write past the MDT component to instantiate the OST one
        common.write_bytes(self.file1_path, bytes(2* 1024 * 1024))

        # CHECK: the OST component matches
        self.run_distributed_successfully(
            "dfind",
            "--text",
            "--output", self.output_filepath,
            "--ost", ost0,
            self.path,
        )
        output = common.get_output_file_list(self.output_filepath)
        self.assertNotIn(
            self.file1_path, output, msg="Unexpected file was reported."
        )

        self.run_distributed_successfully(
            "dfind",
            "--text",
            "--output", self.output_filepath,
            "--ost", ost1,
            self.path,
        )
        output = common.get_output_file_list(self.output_filepath)
        self.assertIn(
            self.file1_path, output, msg="Expected file was not reported."
        )

        self.run_distributed_successfully(
            "dfind",
            "--text",
            "--output", self.output_filepath,
            "--mdt", mdt,
            self.path,
        )
        output = common.get_output_file_list(self.output_filepath)
        self.assertIn(
            self.file1_path, output, msg="Expected file was not reported."
        )

    def test_find_by_ost_mirror(self):
        """A stripe in any mirror of a file matches --ost"""

        self.skip_if_not_lustre()
        ost0, ost1 = self.get_two_targets("osts")

        # one mirror on each OST
        self.run_lfs_or_skip(
            "mirror", "create",
            "-N", "-c", "1", "-i", ost0,
            "-N", "-c", "1", "-i", ost1,
            self.file1_path,
        )

        # write data and resync so that both mirrors are instantiated
        common.write_bytes(self.file1_path, bytes(1024 * 1024))
        self.run_local_successfully(
            "lfs", "mirror", "resync", self.file1_path
        )

        # CHECK: both mirrors match
        self.run_distributed_successfully(
            "dfind",
            "--text",
            "--output", self.output_filepath,
            "--ost", ost0,
            self.path,
        )
        output = common.get_output_file_list(self.output_filepath)
        self.assertIn(
            self.file1_path, output, msg="Expected file was not reported."
        )

        self.run_distributed_successfully(
            "dfind",
            "--text",
            "--output", self.output_filepath,
            "--ost", ost1,
            self.path,
        )
        output = common.get_output_file_list(self.output_filepath)
        self.assertIn(
            self.file1_path, output, msg="Expected file was not reported."
        )

    def test_find_by_ost_overstriping(self):
        """A file with multiple stripes on one OST matches --ost"""

        self.skip_if_not_lustre()
        ost0, ost1 = self.get_two_targets("osts")

        # two stripes on ost0
        self.run_lfs_or_skip(
            "setstripe", "-C", "2", "-o", f"{ost0},{ost0}", self.file1_path
        )

        # CHECK: only ost0 matches
        self.run_distributed_successfully(
            "dfind",
            "--text",
            "--output", self.output_filepath,
            "--ost", ost0,
            self.path,
        )
        output = common.get_output_file_list(self.output_filepath)
        self.assertIn(
            self.file1_path, output, msg="Expected file was not reported."
        )

        self.run_distributed_successfully(
            "dfind",
            "--text",
            "--output", self.output_filepath,
            "--ost", ost1,
            self.path,
        )
        output = common.get_output_file_list(self.output_filepath)
        self.assertNotIn(
            self.file1_path, output, msg="Unexpected file was reported."
        )

    def test_find_by_ost_released(self):
        """An HSM released file has no OST objects, so never matches --ost"""

        self.skip_if_not_lustre()
        ost0, ost1 = self.get_two_targets("osts")

        # file1 on ost0 with data, file2 on ost0 stays as a control
        for path in [self.file1_path, self.file2_path]:
            self.run_local_successfully(
                "lfs", "setstripe", "-c", "1", "-i", ost0, path
            )
            common.write_bytes(path, bytes(1024 * 1024))
        mdt = self.run_local_successfully(
            "lfs", "getstripe", "-m", self.file1_path
        ).stdout.strip()

        # mark file1 as archived without a copytool, then release it,
        # which replaces its layout with one using the released pattern
        self.run_lfs_or_skip(
            "hsm_set", "--exists", "--archived", "--archive-id", "1",
            self.file1_path,
        )
        self.run_lfs_or_skip("hsm_release", self.file1_path)
        state = self.run_local_successfully(
            "lfs", "hsm_state", self.file1_path
        ).stdout
        if "released" not in state:
            self.skipTest(f"File was not released: {state.strip()}")

        # CHECK: the released file no longer matches its old OST
        self.run_distributed_successfully(
            "dfind",
            "--text",
            "--output", self.output_filepath,
            "--ost", f"{ost0},{ost1}",
            self.path,
        )
        output = common.get_output_file_list(self.output_filepath)
        self.assertNotIn(
            self.file1_path, output, msg="Unexpected file was reported."
        )
        self.assertIn(
            self.file2_path, output, msg="Expected file was not reported."
        )

        # CHECK: the released file still matches its MDT
        self.run_distributed_successfully(
            "dfind",
            "--text",
            "--output", self.output_filepath,
            "--mdt", mdt,
            self.path,
        )
        output = common.get_output_file_list(self.output_filepath)
        self.assertIn(
            self.file1_path, output, msg="Expected file was not reported."
        )

    def skip_if_not_lustre(self):
        """Create self.path, skipping the test if it is not on Lustre"""

        common.create_empty_directories(self.path)
        if (
            common.filesystem_type(self.path) != "lustre"
            or os.environ["MFU_ENABLE_LUSTRE"] != "ON"
        ):
            self.skipTest(
                "Path is not on Lustre and/or not compiled with "
                "ENABLE_LUSTRE=ON"
            )

    def get_two_targets(self, targets):
        """Return 2 active MDT (targets="mdts") or OST (targets="osts")
        indices, skipping the test if there are fewer"""

        # lines look like "0: fs-OST0000_UUID ACTIVE"
        result = self.run_local_successfully("lfs", targets, self.path)
        indices = [
            fields[0][:-1]
            for fields in map(str.split, result.stdout.splitlines())
            if len(fields) >= 3 and fields[0].endswith(":")
            and fields[2] == "ACTIVE"
        ]
        if len(indices) < 2:
            self.skipTest(f"Requires at least 2 active {targets}")
        return indices[:2]

    def run_lfs_or_skip(self, *args):
        """Run an lfs command, skipping the test if it is not supported"""

        result = common.run_local("lfs", *args)
        if result.returncode != 0:
            self.skipTest(f"lfs {' '.join(map(str, args))} failed: "
                          f"{result.stderr.strip()}")


def days_to_ns(days):
    return days * 24 * 60 * 60 * 1_000_000_000


if __name__ == "__main__":
    unittest.main()
