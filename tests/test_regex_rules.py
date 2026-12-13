import unittest

from regex_rules import classify


class ClassifierTest(unittest.TestCase):
    def test_grade_prefers_title_and_uses_description_as_fallback(self):
        cases = [
            ("Senior Android разработчик", "Опыт руководства будет плюсом", "senior"),
            ("Мобильный разработчик", "Приглашаем сеньора в проект", "senior"),
            ("Flutter-разработчик", "Помощь лидогенерации не требуется", "unknown"),
            ("Стажёр iOS", "", "junior"),
        ]

        for title, description, expected in cases:
            with self.subTest(title=title):
                self.assertEqual(classify(title, description)["grade"], expected)

    def test_work_format_accounts_for_negation_and_hybrid(self):
        cases = [
            ("Удалённая работа не предусмотрена. Работа в офисе", "офис"),
            ("Гибридный формат: частично удалённая работа", "гибрид"),
            ("Полностью удалённо", "удалённо"),
            ("Помогаем сделать дистанционное обучение доступнее", "не указано"),
        ]

        for description, expected in cases:
            with self.subTest(description=description):
                self.assertEqual(classify("Мобильный разработчик", description)["work_format"], expected)
